package ua.shuliak.samsa.client.mapper

import ua.shuliak.samsa.client.ClientLease
import ua.shuliak.samsa.proto.v1.Lease as ProtoLease

/**
 * Converts a proto [ProtoLease] to a client-side [ClientLease].
 *
 * The resulting lease is always marked as [connected] = true
 * because it came from a successful server response.
 */
internal fun ProtoLease.toClientLease(): ClientLease = ClientLease(
    staticMemberId = staticMemberId,
    groupId = groupId,
    holderId = holderId,
    connected = true
)
