#define _POSIX_C_SOURCE 200809L // clock_gettime under -std=c23
#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdarg.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

[[noreturn]] void die(char *msg) {
  printf("%s\n", msg);
  exit(1);
}

uint64_t monotonic_ms(void) {
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return (uint64_t)now.tv_sec * 1000 + (uint64_t)now.tv_nsec / 1000000;
}

void sched_log(const char *fmt, ...) {
  time_t now = time(NULL);
  struct tm tm;
  localtime_r(&now, &tm);
  char stamp[16];
  strftime(stamp, sizeof stamp, "%H:%M:%S", &tm);
  printf("[%s] ", stamp);
  va_list args;
  va_start(args, fmt);
  vprintf(fmt, args);
  va_end(args);
  printf("\n");
  fflush(stdout);
}

char *copy_string(const char *value) {
  size_t size = strlen(value) + 1;
  char *copy = malloc(size);
  memcpy(copy, value, size);
  return copy;
}

const char *job_state_str(uint32_t s) {
  static const char *names[] = {"QUEUED",    "RUNNING", "COMPLETED",
                                "FAILED",    "CANCELLED", "WAITING",
                                "LOST",      "FAILED_PERMANENT"};
  return s < sizeof names / sizeof names[0] ? names[s] : "UNKNOWN";
}

const char *worker_state_str(uint32_t s) {
  static const char *names[] = {"ALIVE", "SUSPECTED", "DEAD", "DRAINING"};
  return s < sizeof names / sizeof names[0] ? names[s] : "UNKNOWN";
}

/* ---------------- send / receive ---------------- */

bool send_message(int sock, uint8_t type, const uint8_t *payload, uint32_t len) {
  size_t total = 5 + len;
  uint8_t *buf = malloc(total);
  size_t off = 0;
  put_u32(buf, &off, 1 + len);
  put_u8(buf, &off, type);
  if (len > 0) {
    memcpy(buf + off, payload, len);
  }
  size_t sent = 0;
  while (sent < total) {
    ssize_t n = send(sock, buf + sent, total - sent, 0);
    if (n > 0) {
      sent += (size_t)n;
      continue;
    }
    if (n == -1 && errno == EINTR) {
      continue;
    }
    free(buf);
    return false;
  }
  free(buf);
  return true;
}

bool recv_message(int sock, struct Message *msg) {
  uint8_t hdr[5];
  if (recv(sock, hdr, sizeof hdr, MSG_WAITALL) != sizeof hdr) {
    return false;
  }
  size_t off = 0;
  uint32_t len = get_u32(hdr, &off);
  if (len == 0) {
    return false;
  }
  msg->type = (enum MessageType)get_u8(hdr, &off);
  msg->data_len = len - 1;
  msg->data = malloc(msg->data_len + 1);
  if (msg->data_len > 0 &&
      recv(sock, msg->data, msg->data_len, MSG_WAITALL) !=
          (ssize_t)msg->data_len) {
    free(msg->data);
    return false;
  }
  return true;
}

void free_message(struct Message *msg) {
  free(msg->data);
  msg->data = NULL;
}

/* ---------------- encoding ---------------- */

void put_u8(uint8_t *buf, size_t *off, uint8_t v) {
  buf[*off] = v;
  *off += 1;
}

void put_u16(uint8_t *buf, size_t *off, uint16_t v) {
  uint16_t n = htons(v);
  memcpy(buf + *off, &n, sizeof n);
  *off += sizeof n;
}

void put_u32(uint8_t *buf, size_t *off, uint32_t v) {
  uint32_t n = htonl(v);
  memcpy(buf + *off, &n, sizeof n);
  *off += sizeof n;
}

void put_str(uint8_t *buf, size_t *off, const char *s) {
  uint32_t len = strlen(s);
  put_u32(buf, off, len);
  memcpy(buf + *off, s, len);
  *off += len;
}

void put_bytes(uint8_t *buf, size_t *off, const void *data, uint32_t len) {
  put_u32(buf, off, len);
  if (len > 0) {
    memcpy(buf + *off, data, len);
  }
  *off += len;
}

/* ---------------- decoding ---------------- */

uint8_t get_u8(const uint8_t *buf, size_t *off) {
  uint8_t v = buf[*off];
  *off += 1;
  return v;
}

uint16_t get_u16(const uint8_t *buf, size_t *off) {
  uint16_t n;
  memcpy(&n, buf + *off, sizeof n);
  *off += sizeof n;
  return ntohs(n);
}

uint32_t get_u32(const uint8_t *buf, size_t *off) {
  uint32_t n;
  memcpy(&n, buf + *off, sizeof n);
  *off += sizeof n;
  return ntohl(n);
}

char *get_str(const uint8_t *buf, size_t *off) {
  uint32_t len = get_u32(buf, off);
  char *s = malloc(len + 1);
  memcpy(s, buf + *off, len);
  s[len] = '\0';
  *off += len;
  return s;
}

const uint8_t *get_bytes(const uint8_t *buf, size_t *off, uint32_t *len) {
  *len = get_u32(buf, off);
  const uint8_t *data = buf + *off;
  *off += *len;
  return data;
}
