package ua.shuliak.samsa.core.exception

import ua.shuliak.samsa.core.model.GroupId
import java.time.Duration

class AcquireTimeoutException(
    groupId: GroupId,
    timeout: Duration
) : SamsaCoreException("Timed out waiting for free ID in group $groupId after $timeout")
