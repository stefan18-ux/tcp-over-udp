#include <pthread.h>
#include <stdio.h>
#include <cstdlib>
#include <iostream>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <poll.h>
#include <string.h>
#include <cassert>
#include <unordered_map>
#include <sys/timerfd.h>
#include <set>

using namespace std;

std::map<int, struct connection *> cons;
int connectionfd;
// unsigned int seq;
// unordered_map<unsigned int, void*>ready;
struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;


struct  __attribute__((packed)) packet {
    poli_tcp_data_hdr data_header;
    char payload[MAX_DATA_SIZE];
};

int recv_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    pthread_mutex_lock(&cons[conn_id]->con_lock);
    int data_offset = 0;
    connection* con = cons[conn_id];
    while (con->ready[con->seq] && data_offset < len) {
        packet* pack = (packet *)con->ready[con->seq];
        int i = 0;
        for (i = 0; data_offset < len && i < pack->data_header.len; i++, data_offset++)
            buffer[data_offset] = pack->payload[i], size++;
        con->seq++;
    }
    pthread_mutex_unlock(&cons[conn_id]->con_lock);

    return size;
}

void *receiver_handler(void *arg)
{

    char segment[MAX_SEGMENT_SIZE];
    int res;
    DEBUG_PRINT("Starting recviver handler\n");

    while (1) {

        int conn_id = -1;
        do {
            res = recv_message_or_timeout(segment, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);
        
        pthread_mutex_lock(&cons[conn_id]->con_lock);
        
        connection* con = cons[conn_id];
        struct sockaddr_in client_addr = con->servaddr;
        
        // nu cred ca ai ce face cand iti iei timeout la server
        if (res == -1) {
            pthread_mutex_unlock(&cons[conn_id]->con_lock);
            continue;
        }
        packet* pack = (packet*)malloc(sizeof(packet));
        memcpy(pack, segment, MAX_SEGMENT_SIZE);
        unsigned int curr_seq = pack->data_header.seq_num;
        if (curr_seq < con->seq) {
            // doar trimitem ack, ca sa stie ca l-am primit fara sa l mai bag in set
            sendto(con->sockfd, &curr_seq, sizeof(unsigned int), 0, (struct sockaddr *)&client_addr, sizeof(client_addr));
            pthread_mutex_unlock(&cons[conn_id]->con_lock);
            continue;
        }
        con->ready[curr_seq] = (void*)pack;
        sendto(con->sockfd, &curr_seq, sizeof(unsigned int), 0, (struct sockaddr *)&client_addr, sizeof(client_addr));

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }

}

int wait4connect(uint32_t ip, uint16_t port)
{
    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    
    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    }
    if (setsockopt(connectionfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    }

    struct sockaddr_in server_addr;
    socklen_t addr_len = sizeof(server_addr);
    memset(&server_addr, 0, sizeof(server_addr));

    struct sockaddr_in client_addr;
    addr_len = sizeof(client_addr);
    memset(&client_addr, 0, sizeof(client_addr));
    int len = sizeof(struct poli_tcp_ctrl_hdr) + sizeof(struct poli_tcp_data_hdr);
    char* buf = (char *)malloc(len);
    
    // aici primeste practic pe portul 8032 pe socketul de listen, si aici trebuia bind pentru ca altfel nu stiai exact pe ce port trimiti
    int rc = recvfrom(connectionfd, buf, len, 0, (struct sockaddr *)&client_addr, &addr_len);
    while (rc < 0)
        rc = recvfrom(connectionfd, buf, len, 0, (struct sockaddr *)&client_addr, &addr_len);
    con->servaddr = client_addr;
    
    struct poli_tcp_ctrl_hdr* packet = (struct poli_tcp_ctrl_hdr*)(buf + sizeof(struct poli_tcp_data_hdr));
    struct poli_tcp_data_hdr* data_packet = (struct poli_tcp_data_hdr*)buf;    
    packet->ack_num = data_packet->seq_num + 1;
    data_packet->seq_num = 0;
    data_packet->type |= ACK;
    
    // serveru stie acum cui sa-i trimita doar ca trimite dupa portul random asociat de SO
    sendto(con->sockfd, buf, len, 0, (struct sockaddr *)&client_addr, sizeof(client_addr));

    // ultimul receive in care se trimite ack
    rc = recvfrom(con->sockfd, buf, len, 0, (struct sockaddr *)&client_addr, &addr_len);
    while (rc < 0) {
        sendto(con->sockfd, buf, len, 0, (struct sockaddr *)&client_addr, sizeof(client_addr));
        rc = recvfrom(con->sockfd, buf, len, 0, (struct sockaddr *)&client_addr, &addr_len);    
    }
    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on a connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 1;    
    spec.it_value.tv_nsec = 0;    
    spec.it_interval.tv_sec = 1;    
    spec.it_interval.tv_nsec = 0;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;    

    pthread_mutex_init(&con->con_lock, NULL);
    con->conn_id = cons.size();
    cons[con->conn_id] = con; 
    con->ready = unordered_map<unsigned int, void*>();

    DEBUG_PRINT("Connection established!");

    return con->conn_id;
}

void init_receiver(int recv_buffer_bytes)
{
    pthread_t thread1;
    int ret;

    connectionfd = socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in address;
    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(8032);
    bind(connectionfd, (struct sockaddr*)&address, sizeof(address));
    setsockopt(connectionfd, SOL_SOCKET, SO_RCVBUF, &recv_buffer_bytes, sizeof(recv_buffer_bytes));

    ret = pthread_create( &thread1, NULL, receiver_handler, NULL);
    assert(ret == 0);
}
