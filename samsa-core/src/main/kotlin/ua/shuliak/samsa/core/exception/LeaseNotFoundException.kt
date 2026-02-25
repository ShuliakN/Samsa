package ua.shuliak.samsa.core.exception

import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.StaticMemberId

class LeaseNotFoundException(
    groupId: GroupId,
    memberId: StaticMemberId
) : SamsaCoreException("Lease not found: group=$groupId, memberId=$memberId")
