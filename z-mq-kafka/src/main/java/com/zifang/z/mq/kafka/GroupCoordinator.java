package com.zifang.z.mq.kafka;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Kafka 消费组协调器（内存版 GroupCoordinator）.
 * <p>
 * 支持 JoinGroup / SyncGroup 的经典再均衡协议（非 static membership）：
 * 新成员加入抬 generation，老成员心跳收到 {@code REBALANCE_IN_PROGRESS} 后重入 JoinGroup，
 * 全员到齐后 leader 拿到成员清单并在 SyncGroup 提交分配，follower 阻塞等待 leader 提交。
 */
public class GroupCoordinator {

    public static class Protocol {
        public final String name;
        public final byte[] metadata;

        public Protocol(String name, byte[] metadata) {
            this.name = name;
            this.metadata = metadata;
        }
    }

    public static class JoinRequest {
        public String groupId;
        public String memberId;
        public String clientId;
        public String clientHost;
        public String protocolType = "consumer";
        public List<Protocol> protocols = new ArrayList<>();
        public int sessionTimeoutMs = 10_000;
        public int rebalanceTimeoutMs = 30_000;
    }

    public static class MemberInfo {
        public final String memberId;
        public final byte[] metadata;

        public MemberInfo(String memberId, byte[] metadata) {
            this.memberId = memberId;
            this.metadata = metadata;
        }
    }

    public static class JoinResult {
        public short errorCode = KafkaErrors.NONE;
        public String errorMessage;
        public int generationId;
        public String protocolName;
        public String leaderId;
        public String memberId;
        public List<MemberInfo> members = new ArrayList<>();
    }

    public static class SyncRequest {
        public String groupId;
        public int generationId;
        public String memberId;
        public Map<String, byte[]> assignments = new LinkedHashMap<>();
    }

    public static class SyncResult {
        public short errorCode = KafkaErrors.NONE;
        public String errorMessage;
        public byte[] assignment = new byte[0];
    }

    public static class MemberDescription {
        public final String memberId;
        public final String clientId;
        public final String clientHost;
        public final byte[] metadata;
        public final byte[] assignment;

        public MemberDescription(String memberId, String clientId, String clientHost,
                                 byte[] metadata, byte[] assignment) {
            this.memberId = memberId;
            this.clientId = clientId;
            this.clientHost = clientHost;
            this.metadata = metadata;
            this.assignment = assignment;
        }
    }

    public static class GroupDescription {
        public final String groupId;
        public final String state;
        public final String protocolType;
        public final String protocolName;
        public final List<MemberDescription> members;

        public GroupDescription(String groupId, String state, String protocolType,
                                String protocolName, List<MemberDescription> members) {
            this.groupId = groupId;
            this.state = state;
            this.protocolType = protocolType;
            this.protocolName = protocolName;
            this.members = members;
        }
    }

    public static class GroupListing {
        public final String groupId;
        public final String protocolType;

        public GroupListing(String groupId, String protocolType) {
            this.groupId = groupId;
            this.protocolType = protocolType;
        }
    }

    private static final class Member {
        final String memberId;
        String clientId;
        String clientHost;
        List<Protocol> protocols;
        int joinedGeneration;
        long lastHeartbeat;

        Member(String memberId, String clientId, String clientHost) {
            this.memberId = memberId;
            this.clientId = clientId;
            this.clientHost = clientHost;
        }
    }

    private static final class Group {
        final String groupId;
        String protocolType = "consumer";
        String protocolName;
        String leaderId;
        int generationId;
        final LinkedHashMap<String, Member> members = new LinkedHashMap<>();
        final Map<String, byte[]> assignments = new LinkedHashMap<>();
        boolean leaderSynced;
        long rebalanceStartMs;

        Group(String groupId) {
            this.groupId = groupId;
        }

        boolean isStable() {
            if (members.isEmpty()) {
                return true;
            }
            for (Member m : members.values()) {
                if (m.joinedGeneration != generationId) {
                    return false;
                }
            }
            return leaderSynced;
        }
    }

    private final Map<String, Group> groups = new ConcurrentHashMap<>();
    private final Object lock = new Object();
    private final long maxJoinWaitMs;

    public GroupCoordinator() {
        this(Long.getLong("z.mq.kafka.joinWaitMs", 10_000L));
    }

    public GroupCoordinator(long maxJoinWaitMs) {
        this.maxJoinWaitMs = maxJoinWaitMs;
    }

    public JoinResult joinGroup(JoinRequest req) {
        synchronized (lock) {
            Group group = groups.computeIfAbsent(req.groupId, Group::new);
            boolean wasEmpty = group.members.isEmpty();
            boolean isNewMember = req.memberId == null || req.memberId.isEmpty()
                    || !group.members.containsKey(req.memberId);

            Member member;
            if (isNewMember) {
                String newId = req.memberId != null && !req.memberId.isEmpty()
                        ? req.memberId
                        : generateMemberId(req.clientId);
                member = new Member(newId, req.clientId, req.clientHost);
                group.members.put(newId, member);
                if (wasEmpty) {
                    group.generationId++;
                    group.leaderId = newId;
                } else {
                    group.generationId++;
                    group.leaderSynced = false;
                    group.assignments.clear();
                }
                group.rebalanceStartMs = System.currentTimeMillis();
            } else {
                member = group.members.get(req.memberId);
                member.clientId = req.clientId;
                member.clientHost = req.clientHost;
                if (group.protocolName == null && group.generationId == 0) {
                    group.generationId = 1;
                }
            }
            member.protocols = req.protocols == null ? new ArrayList<>() : req.protocols;
            member.joinedGeneration = group.generationId;
            if (req.protocolType != null && !req.protocolType.isEmpty()) {
                group.protocolType = req.protocolType;
            }
            group.protocolName = selectProtocol(group);
            if (group.leaderId == null || !group.members.containsKey(group.leaderId)) {
                group.leaderId = group.members.keySet().iterator().next();
            }
            if (group.members.size() == 1) {
                group.leaderSynced = false;
                group.assignments.clear();
            }

            long deadline = System.currentTimeMillis()
                    + Math.min(maxJoinWaitMs, req.rebalanceTimeoutMs > 0 ? req.rebalanceTimeoutMs : maxJoinWaitMs);
            while (!allJoined(group)) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    // 超时未归队的成员按本轮已加入处理，避免无限挂起
                    for (Member m : group.members.values()) {
                        m.joinedGeneration = group.generationId;
                    }
                    break;
                }
                try {
                    lock.wait(Math.min(remaining, 200L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }

            JoinResult res = new JoinResult();
            res.generationId = group.generationId;
            res.protocolName = group.protocolName;
            res.leaderId = group.leaderId;
            res.memberId = member.memberId;
            if (member.memberId.equals(group.leaderId)) {
                for (Member m : group.members.values()) {
                    res.members.add(new MemberInfo(m.memberId, primaryMetadata(m, group.protocolName)));
                }
            }
            return res;
        }
    }

    public SyncResult syncGroup(SyncRequest req) {
        synchronized (lock) {
            SyncResult res = new SyncResult();
            Group group = groups.get(req.groupId);
            if (group == null || !group.members.containsKey(req.memberId)) {
                res.errorCode = KafkaErrors.UNKNOWN_MEMBER_ID;
                res.errorMessage = "Unknown member id";
                return res;
            }
            if (req.generationId != group.generationId) {
                res.errorCode = KafkaErrors.ILLEGAL_GENERATION;
                res.errorMessage = "Illegal generation";
                return res;
            }
            boolean isLeader = req.memberId.equals(group.leaderId);
            if (isLeader) {
                group.assignments.clear();
                if (req.assignments != null) {
                    for (Map.Entry<String, byte[]> e : req.assignments.entrySet()) {
                        group.assignments.put(e.getKey(), e.getValue() == null ? new byte[0] : e.getValue());
                    }
                }
                // leader 没给出的成员补空分配
                for (String id : group.members.keySet()) {
                    group.assignments.putIfAbsent(id, new byte[0]);
                }
                group.leaderSynced = true;
                lock.notifyAll();
            } else {
                long deadline = System.currentTimeMillis() + maxJoinWaitMs;
                while (!group.leaderSynced || req.generationId != group.generationId
                        || !group.members.containsKey(req.memberId)) {
                    long remaining = deadline - System.currentTimeMillis();
                    if (remaining <= 0) {
                        break;
                    }
                    try {
                        lock.wait(Math.min(remaining, 200L));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                if (req.generationId != group.generationId) {
                    res.errorCode = KafkaErrors.ILLEGAL_GENERATION;
                    res.errorMessage = "Illegal generation";
                    return res;
                }
            }
            byte[] assignment = group.assignments.get(req.memberId);
            res.assignment = assignment == null ? new byte[0] : assignment;
            return res;
        }
    }

    public short heartbeat(String groupId, String memberId, int generationId) {
        synchronized (lock) {
            Group group = groups.get(groupId);
            if (group == null || !group.members.containsKey(memberId)) {
                return KafkaErrors.UNKNOWN_MEMBER_ID;
            }
            Member m = group.members.get(memberId);
            m.lastHeartbeat = System.currentTimeMillis();
            if (generationId != group.generationId) {
                return generationId < group.generationId
                        ? KafkaErrors.REBALANCE_IN_PROGRESS : KafkaErrors.ILLEGAL_GENERATION;
            }
            if (!allJoined(group)) {
                return KafkaErrors.REBALANCE_IN_PROGRESS;
            }
            return KafkaErrors.NONE;
        }
    }

    public short leaveGroup(String groupId, String memberId) {
        synchronized (lock) {
            Group group = groups.get(groupId);
            if (group == null || !group.members.containsKey(memberId)) {
                return KafkaErrors.UNKNOWN_MEMBER_ID;
            }
            group.members.remove(memberId);
            group.assignments.remove(memberId);
            group.generationId++;
            group.leaderSynced = false;
            if (group.leaderId != null && !group.members.containsKey(group.leaderId)) {
                group.leaderId = group.members.isEmpty() ? null : group.members.keySet().iterator().next();
            }
            for (Member m : group.members.values()) {
                // 剩余成员需要感知再均衡
                m.joinedGeneration = Math.min(m.joinedGeneration, group.generationId - 1);
            }
            if (group.members.size() == 1) {
                Member only = group.members.values().iterator().next();
                only.joinedGeneration = group.generationId;
                group.leaderId = only.memberId;
            }
            if (group.members.isEmpty()) {
                group.protocolName = null;
            }
            lock.notifyAll();
            return KafkaErrors.NONE;
        }
    }

    public List<GroupDescription> describeGroups(List<String> names) {
        synchronized (lock) {
            List<GroupDescription> out = new ArrayList<>();
            List<String> targets = names == null || names.isEmpty()
                    ? new ArrayList<>(groups.keySet()) : names;
            for (String name : targets) {
                Group g = groups.get(name);
                if (g == null) {
                    out.add(new GroupDescription(name, "Dead", "", "", new ArrayList<>()));
                    continue;
                }
                List<MemberDescription> members = new ArrayList<>();
                for (Member m : g.members.values()) {
                    byte[] assignment = g.assignments.get(m.memberId);
                    members.add(new MemberDescription(m.memberId, m.clientId, m.clientHost,
                            primaryMetadata(m, g.protocolName), assignment == null ? new byte[0] : assignment));
                }
                String state = g.isStable() ? "Stable" : "PreparingRebalance";
                out.add(new GroupDescription(g.groupId, state, g.protocolType, g.protocolName, members));
            }
            return out;
        }
    }

    public List<GroupListing> listGroups() {
        synchronized (lock) {
            List<GroupListing> out = new ArrayList<>();
            for (Group g : groups.values()) {
                out.add(new GroupListing(g.groupId, g.protocolType));
            }
            return out;
        }
    }

    public java.util.Set<String> groupIds() {
        return new java.util.TreeSet<>(groups.keySet());
    }

    private boolean allJoined(Group group) {
        for (Member m : group.members.values()) {
            if (m.joinedGeneration != group.generationId) {
                return false;
            }
        }
        return true;
    }

    private String selectProtocol(Group group) {
        if (group.members.isEmpty()) {
            return null;
        }
        Member first = group.members.values().iterator().next();
        if (first.protocols == null || first.protocols.isEmpty()) {
            return "";
        }
        for (Protocol candidate : first.protocols) {
            boolean supportedByAll = true;
            for (Member m : group.members.values()) {
                boolean found = false;
                if (m.protocols != null) {
                    for (Protocol p : m.protocols) {
                        if (p.name != null && p.name.equals(candidate.name)) {
                            found = true;
                            break;
                        }
                    }
                }
                if (!found) {
                    supportedByAll = false;
                    break;
                }
            }
            if (supportedByAll) {
                return candidate.name;
            }
        }
        return first.protocols.get(0).name;
    }

    private byte[] primaryMetadata(Member member, String protocolName) {
        if (member.protocols != null) {
            for (Protocol p : member.protocols) {
                if (p.name != null && p.name.equals(protocolName) && p.metadata != null) {
                    return p.metadata;
                }
            }
            if (!member.protocols.isEmpty() && member.protocols.get(0).metadata != null) {
                return member.protocols.get(0).metadata;
            }
        }
        return new byte[0];
    }

    private String generateMemberId(String clientId) {
        String prefix = clientId == null || clientId.isEmpty() ? "member" : clientId;
        return prefix + "-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    /** 供测试 / 运维读取已登记 member 字节（不影响协议）。 */
    byte[] protocolMetadata(String groupId, String memberId) {
        synchronized (lock) {
            Group g = groups.get(groupId);
            if (g == null) {
                return null;
            }
            Member m = g.members.get(memberId);
            if (m == null) {
                return null;
            }
            return primaryMetadata(m, g.protocolName);
        }
    }

    static String hostToString(String host) {
        return host == null ? "" : new String(host.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
    }
}
