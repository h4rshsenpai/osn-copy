#include "protocol.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

/* The header layout is part of the wire format: it must never change size. */
_Static_assert(sizeof(msg_header_t) == 12, "msg_header_t must be 12 bytes");

const char *msg_type_name(uint16_t type)
{
    switch ((msg_type_t)type) {
    case MSG_DISCOVERY_REQUEST:          return "DiscoveryRequest";
    case MSG_DISCOVERY_RESPONSE:         return "DiscoveryResponse";
    case MSG_WORKER_REGISTER:            return "WorkerRegister";
    case MSG_WORKER_HEARTBEAT:           return "WorkerHeartbeat";
    case MSG_WORKER_JOB_EVENT:           return "WorkerJobEvent";
    case MSG_WORKER_MARK_DRAINING:       return "MarkDraining";
    case MSG_WORKER_CACHE_INVENTORY:     return "WorkerCacheInventory";
    case MSG_WORKER_REGISTER_RESPONSE:   return "WorkerRegisterResponse";
    case MSG_WORKER_HEARTBEAT_RESPONSE:  return "WorkerHeartbeatResponse";
    case MSG_WORKER_START_JOB:           return "WorkerStartJob";
    case MSG_KILL_JOB:                   return "KillJob";
    case MSG_CLIENT_LOGIN:               return "ClientLogin";
    case MSG_CLIENT_HEARTBEAT:           return "ClientHeartbeat";
    case MSG_SUBMIT_JOB:                 return "SubmitJob";
    case MSG_NODES_REQUEST:              return "NodesRequest";
    case MSG_STATUS_REQUEST:             return "StatusRequest";
    case MSG_LOGS_REQUEST:               return "LogsRequest";
    case MSG_LOGS_UNFOLLOW:              return "LogsUnfollow";
    case MSG_CANCEL_JOB:                 return "CancelJob";
    case MSG_MIGRATE_JOB:                return "MigrateJob";
    case MSG_CRONS_REQUEST:              return "CronsRequest";
    case MSG_CANCEL_CRON:                return "CancelCron";
    case MSG_CLIENT_LOGIN_RESPONSE:      return "ClientLoginResponse";
    case MSG_SUBMIT_JOB_RESPONSE:        return "SubmitJobResponse";
    case MSG_NODES_RESPONSE:             return "NodesResponse";
    case MSG_STATUS_RESPONSE:            return "StatusResponse";
    case MSG_LOGS_DATA:                  return "LogsData";
    case MSG_LOGS_END:                   return "LogsEnd";
    case MSG_COMMAND_RESPONSE:           return "CommandResponse";
    case MSG_CRONS_RESPONSE:             return "CronsResponse";
    case MSG_EVENT:                      return "Event";
    }
    return "Unknown";
}

const char *worker_state_name(worker_state_t state)
{
    switch (state) {
    case WORKER_ALIVE:     return "ALIVE";
    case WORKER_SUSPECTED: return "SUSPECTED";
    case WORKER_DEAD:      return "DEAD";
    case WORKER_DRAINING:  return "DRAINING";
    }
    return "UNKNOWN";
}

const char *proto_status_name(proto_status_t status)
{
    switch (status) {
    case ST_OK:             return "OK";
    case ST_QUEUE_FULL:     return "QUEUE_FULL";
    case ST_NOT_FOUND:      return "NOT_FOUND";
    case ST_BAD_REQUEST:    return "BAD_REQUEST";
    case ST_BAD_DEPENDENCY: return "BAD_DEPENDENCY";
    case ST_INVALID_STATE:  return "INVALID_STATE";
    case ST_ERROR:          return "ERROR";
    }
    return "UNKNOWN";
}
