#ifndef DISCOVERY_H
#define DISCOVERY_H

#include <netinet/in.h>
#include <stddef.h>
#include <stdint.h>

/*
    UDP discovery wire format, shared by both sides.
    request:  u8 DISCOVERY_REQUEST | u8 id
    response: u8 DISCOVERY_RESPONSE | u8 id | u16 scheduler tcp port
*/

constexpr int DISCOVERY_PORT_DEFAULT = 9999;
constexpr uint8_t DISCOVERY_ID = 42;
constexpr size_t DISCOVERY_REQUEST_LEN = 2;
constexpr size_t DISCOVERY_RESPONSE_LEN = 4;

// scheduler: bind the discovery responder (port in network byte order);
// dies on failure. Defined in scheduler/discovery.c
int discovery_listen(in_port_t port);
// scheduler: answer one pending request with our tcp port (network order)
void discovery_respond(int sock, in_port_t tcp_port);

// client: broadcast a request on disc_port and wait for a reply.
// *addr and *port hold the scheduler's address and tcp port on success.
// Defined in client/discovery.c
bool discovery_find(in_port_t disc_port, in_addr_t *addr, in_port_t *port);

#endif
