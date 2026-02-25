package ua.shuliak.samsa.core.exception

import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.StaticMemberId

class LeaseAlreadyExistsException(
    groupId: GroupId,
    memberId: StaticMemberId
) : SamsaCoreException("Lease already exists: group=$groupId, memberId=$memberId")
