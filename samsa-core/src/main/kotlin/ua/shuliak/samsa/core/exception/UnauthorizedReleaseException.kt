package ua.shuliak.samsa.core.exception

import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.StaticMemberId

class UnauthorizedReleaseException(
    memberId: StaticMemberId,
    holderId: HolderId
) : SamsaCoreException("Holder $holderId is not authorized to release lease $memberId")
