package ua.shuliak.samsa.server.adapter

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedDeque
import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.Lease
import ua.shuliak.samsa.core.model.StaticMemberId
import ua.shuliak.samsa.core.port.LeaseRepository

class InMemoryLeaseRepository : LeaseRepository {

    private val groups = ConcurrentHashMap<GroupId, GroupShard>()

    private class GroupShard {
        val leases = ConcurrentHashMap<StaticMemberId, Lease>()
        val freeIds = ConcurrentLinkedDeque<StaticMemberId>()
    }

    override fun findByGroupAndMemberId(groupId: GroupId, memberId: StaticMemberId): Lease? =
        groups[groupId]?.leases?.get(memberId)

    override fun findFreeByGroup(groupId: GroupId): Lease? {
        val shard = groups[groupId] ?: return null
        return shard.leases.values.firstOrNull { it.isFree() }
    }

    override fun findAllByGroup(groupId: GroupId): List<Lease> =
        groups[groupId]?.leases?.values?.toList() ?: emptyList()

    override fun findAllExpired(now: Instant): List<Lease> =
        groups.values.flatMap { shard -> shard.leases.values.filter { it.isExpired(now) } }

    override fun save(lease: Lease): Lease {
        val shard = shardFor(lease.groupId)
        shard.leases[lease.staticMemberId] = lease
        if (lease.isFree()) {
            shard.freeIds.addLast(lease.staticMemberId)
        }
        return lease
    }

    override fun saveIfAbsent(lease: Lease): Boolean {
        val shard = shardFor(lease.groupId)
        val absent = shard.leases.putIfAbsent(lease.staticMemberId, lease) == null
        if (absent && lease.isFree()) {
            shard.freeIds.addLast(lease.staticMemberId)
        }
        return absent
    }

    override fun updateIfPresent(groupId: GroupId, memberId: StaticMemberId, update: (Lease) -> Lease): Lease? {
        val shard = groups[groupId] ?: return null
        var result: Lease? = null
        var transitionedToFree = false
        shard.leases.computeIfPresent(memberId) { _, current ->
            val updated = update(current)
            result = updated
            transitionedToFree = current.isLeased() && updated.isFree()
            updated
        }
        if (transitionedToFree) {
            shard.freeIds.addLast(memberId)
        }
        return result
    }

    override fun claimFirstFree(groupId: GroupId, update: (Lease) -> Lease): Lease? {
        val shard = groups[groupId] ?: return null
        while (true) {
            val memberId = shard.freeIds.poll() ?: return null
            var claimed: Lease? = null
            shard.leases.compute(memberId) { _, current ->
                if (current != null && current.isFree()) {
                    update(current).also { claimed = it }
                } else {
                    current
                }
            }
            if (claimed != null) return claimed
            // stale entry — another thread claimed it, try next
        }
    }

    private fun shardFor(groupId: GroupId): GroupShard =
        groups.computeIfAbsent(groupId) { GroupShard() }
}
