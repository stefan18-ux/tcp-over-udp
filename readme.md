# Transport Protocol over UDP with Sliding Window, Retransmissions, and ACKs

This project implements a higher-level transport protocol inspired by TCP on top of UDP. It uses sliding window mechanisms, retransmissions on timeout, and acknowledgments (ACKs). The main components are:

## Components

### Sender (Client)
- Sends data to a server using packets with sequence numbers.
- Maintains a queue and a map for retransmissions.
- Synchronization between threads is done using mutexes and shared data structures.

### Receiver (Server)
- Receives packets, stores them in an ordered map.
- Delivers received data to the application.

Communication is carried out via UDP using `sendto` and `recvfrom` system calls. Thread synchronization uses mutexes and shared data structures.

## Architecture Diagram

The architecture of the Transmission Control Protocol (TCP) implemented in this project is designed to be efficient and fast, suitable for real-time scenarios. The diagram below illustrates the key components and their interactions within the protocol stack.

![Architecture Diagram](scheme.png)

## Main Data Structures

```cpp
struct connection {
int sockfd; // UDP socket descriptor
int conn_id; // Unique connection ID
struct sockaddr_in servaddr; // Server address (destination)
pthread_mutex_t con_lock; // Mutex for synchronization
int max_window_seq;              // Maximum number of packets in flight (window size)
std::queue<void*> coada;         // Queue of packets ready to send
unsigned int seq;                // Current sequence number for packets
std::unordered_map<unsigned int, void*> ready;    // For receiver: received packets indexed by sequence number
};

struct attribute((packed)) packet {
poli_tcp_data_hdr data_header; // Defined in protocol.h: contains seq_num, len, type
char payload[MAX_DATA_SIZE]; // Payload data
};
```


`MAX_DATA_SIZE` is the maximum size of the payload data (macro defined in `lib.h`).

## Sender Initialization

`init_sender(int speed, int delay)`

Calculates the sliding window size (`max_window_size`) as:

```bash
max_window_size = (speed * delay * 1e3) / MAX_SEGMENT_SIZE / 8 + 1;
```


- `speed`: bandwidth in Mbps  
- `delay`: RTT delay in ms

Creates a `sender_handler` thread that continuously waits for ACKs or timeouts.

## Connection Setup (Client)

`setup_connection(uint32_t ip, uint16_t port)`

- Allocates and initializes a `struct connection *con`.
- Opens a UDP socket (`socket(AF_INET, SOCK_DGRAM, 0)`) and sets a receive timeout (`SO_RCVTIMEO`).
- Performs a 3-step handshake (TCP-like):
  1. Sends a SYN packet with `seq_num = 0`.
  2. Waits for SYN-ACK from the server and stores `servaddr` (IP + port).
  3. Sends final ACK with `seq_num = 1`.
- Sets up polling for data and timer file descriptors.
- Initializes the mutex and adds the connection to the global map `cons`.

## Sending Data

`int send_data(int conn_id, char *buffer, int len)`

- Locks the connection mutex (`con_lock`).
- Computes the number of packets to send within the current window:

```cpp
packets = min(max_window_seq, ceil(len / MAX_DATA_SIZE))
```
- Fragments the data into packets of size up to `MAX_DATA_SIZE`:

```cpp
for (k = 0; k < packets; ++k) {
packet *pack = malloc(sizeof(packet));
pack->data_header.seq_num = seq++;
pack->data_header.len = payload_length;
memcpy(pack->payload, buffer + offset, length);
con->coada.push(pack);
}
```

- Unlocks the mutex and returns the total number of bytes taken.

## Sender Handler Thread

`void *sender_handler(void *arg)`

- Runs in a separate thread to:
- Receive data or timeout events using `recv_message_or_timeout`.
- On timeout (`res == -1`), retransmits all segments stored in the local `resend` map, then fills the window from the queue.
- On receiving an ACK (`res >= 0`), removes acknowledged packets from `resend` and extends the window by sending new packets from the queue.
- Uses a local `std::map<unsigned int, void*> resend` to track packets in flight not yet acknowledged.
- Protects shared data with mutex `con_lock`.

## Synchronization and Timeout

- `pthread_mutex_t con_lock`: prevents concurrent access conflicts between `send_data` and `sender_handler` when accessing queue or connection state.
- `timerfd` and `poll` are used to detect missing ACKs and trigger retransmissions every 1 second.

## Server Components (Receiver)

### Initialization (`init_receiver` & `wait4connect`)
- Opens a UDP socket on port 8032 and sets its receive buffer.
- Creates a `receiver_handler` thread running continuously.
- In `wait4connect`, performs TCP-like handshake:
- Receives SYN from client on a listening socket.
- Sends SYN-ACK and stores client address in the `connection`.
- Waits for final ACK and validates the connection.
- Sets up polling for socket data and timer expiration.

### Receiver Handler (`receiver_handler`)
- Continuously listens for UDP segments from the client.
- For each received segment:
- Locks the connection mutex.
- Copies data into a new `packet` object.
- Checks the sequence number (`seq_num`):
  - If less than `con->seq` (already processed), replies with ACK only.
  - Else, stores the packet in `con->ready[curr_seq]` (unordered_map) for reordering.
- Sends an ACK (unsigned int with `seq_num + 1`) back to the client.
- Unlocks the mutex.

### Reading Data (`recv_data`)
- Locks the mutex and tries to copy the received data into the application buffer.
- Iterates from `con->seq`, extracts payloads from `con->ready` in order.
- Updates `con->seq` for the next call, then unlocks the mutex.

## Final Notes

- STL containers (`std::queue`, `std::map`, `std::unordered_map`) initialize automatically.
- Supports multiple simultaneous connections, stored in the global map `cons`.
- No advanced error handling or congestion control is implemented yet, but the basic sliding window mechanism is respected.

  


