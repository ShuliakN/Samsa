package ua.shuliak.samsa.core.event

import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.StaticMemberId

sealed interface LeaseEvent {
    val groupId: GroupId
    val staticMemberId: StaticMemberId
}

data class LeaseAcquired(
    override val groupId: GroupId,
    override val staticMemberId: StaticMemberId,
    val holderId: HolderId
) : LeaseEvent

data class LeaseReleased(
    override val groupId: GroupId,
    override val staticMemberId: StaticMemberId,
    val previousHolderId: HolderId
) : LeaseEvent

data class LeaseExpired(
    override val groupId: GroupId,
    override val staticMemberId: StaticMemberId,
    val previousHolderId: HolderId
) : LeaseEvent
