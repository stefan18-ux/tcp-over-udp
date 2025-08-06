#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include <iostream>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <string.h>
#include <cassert>
#include <poll.h>
#include <sys/timerfd.h>

using namespace std;

std::map<int, struct connection *> cons;
int max_window_size;
unsigned int seq;
struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

struct  __attribute__((packed)) packet {
    poli_tcp_data_hdr data_header;
    char payload[MAX_DATA_SIZE];
};

int send_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    pthread_mutex_lock(&cons[conn_id]->con_lock);

    // din ce am citit eu oricum pun in conexiune window_size * (max_segment_size - alea 2 headere)
    // deci eu iau datele si incerc sa pun in cate 4 pachete pot cat de multi bytes pot, practic payload_size maxim in fiecare
    int packets = cons[conn_id]->max_window_seq;
    int max_size = MAX_DATA_SIZE;
    int q = len / max_size;
    if (q < packets) {
        if (len % max_size)
            packets = q + 1;
        else packets = q;
    }
    
    int data_offset = 0;
    for (int k = 0; k < packets; k++) {
        packet* pack = (packet *)malloc(sizeof(packet));
        pack->data_header.seq_num = seq;
        size_t i = 0;
        int curr_len = 0;
        for (i = 0; i < MAX_DATA_SIZE && data_offset < len; i++, data_offset++)
            pack->payload[i] = buffer[data_offset], curr_len++, size++;
        
        seq++;
        pack->data_header.len = curr_len;
        cons[conn_id]->coada.push(pack);
    }

    pthread_mutex_unlock(&cons[conn_id]->con_lock);

    return size;
}

void *sender_handler(void *arg)
{
    int res = 0;
    char buf[MAX_SEGMENT_SIZE];
    map<unsigned int, void*>resend;

    while (1) {

        if (cons.size() == 0) {
            continue;
        }
        int conn_id = -1;
        do {
            res = recv_message_or_timeout(buf, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        pthread_mutex_lock(&cons[conn_id]->con_lock);
        
        connection* con = cons[conn_id];
        struct sockaddr_in server_addr = con->servaddr;
        
        if (res == -1) {
            // retransmite pachetele fara ack primit
            for (auto i : resend)
                sendto(con->sockfd, i.second, sizeof(packet), 0, (struct sockaddr *)&server_addr, sizeof(server_addr));
            
            // daca nu erau pachete fara ack primit putem transmite din coada
            int canSend = con->max_window_seq - resend.size();
            while (canSend > 0 && !con->coada.empty()) {
                packet* pack = (packet *)con->coada.front();
                con->coada.pop();
                canSend--;
                unsigned short curr_seq = pack->data_header.seq_num;
                resend[curr_seq] = (void *)pack;
                sendto(con->sockfd, pack, sizeof(packet), 0, (struct sockaddr *)&server_addr, sizeof(server_addr));
            }
            
            pthread_mutex_unlock(&cons[conn_id]->con_lock);
            continue;
        }
        // daca ai ajuns aici e clar ca ai un ack
        // poti sa continui trimiterea doar daca primul pachet din resend e mai mic decat fereastra
        // practic trimiti atata timp cat coada.front() - window_size <= map.front()
        unsigned int ack = *((unsigned int *) buf);
        resend.erase(ack);

        if (resend.size() == 0) {
            int canSend = con->max_window_seq;
            while (canSend > 0 && !con->coada.empty()) {
                packet* pack = (packet *)con->coada.front();
                con->coada.pop();
                canSend--;
                unsigned short curr_seq = pack->data_header.seq_num;
                resend[curr_seq] = (void *)pack;
                sendto(con->sockfd, pack, sizeof(packet), 0, (struct sockaddr *)&server_addr, sizeof(server_addr));
            }
        }
        else {
            // auto it = resend.begin();
            // int last_ack = it->first;
            // while (!con->coada.empty() && 
            // ((packet *)con->coada.front())->data_header.seq_num
            // - last_ack < con->max_window_seq) {
            //     packet* pack = (packet *)con->coada.front();
            //     con->coada.pop();
            //     unsigned short curr_seq = pack->data_header.seq_num;
            //     resend[curr_seq] = (void *)pack;
            //     sendto(con->sockfd, pack, sizeof(packet), 0, (struct sockaddr *)&server_addr, sizeof(server_addr));
            // }
        }
        
        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }
}

int setup_connection(uint32_t ip, uint16_t port)
{
    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);

    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    }

    int len = sizeof(struct poli_tcp_data_hdr) + sizeof(struct poli_tcp_ctrl_hdr);
    char* buf = (char *)malloc(len);
    struct poli_tcp_data_hdr* data_packet = (struct poli_tcp_data_hdr *) buf;
    data_packet->seq_num = 0;
    data_packet->type = SYN;
    
    struct sockaddr_in server_addr;
    socklen_t addr_len = sizeof(server_addr);
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = ip;
    server_addr.sin_port = port; 
    
    // n ai nevoie de un anumit port de pe care sa trimiti, trebuie doar sa trimiti la server,
    // adica la o anumita adresa si la un anumit port
    sendto(con->sockfd, buf, len, 0, (struct sockaddr *)&server_addr, sizeof(server_addr));

    // tot ce trebuie sa faci e sa salvezi in conexiune portul de pe care trimite serverul si cam atat
    int rc = recvfrom(con->sockfd, buf, len, 0, (struct sockaddr *)&server_addr, &addr_len);
    while (rc < 0) {
        sendto(con->sockfd, buf, len, 0, (struct sockaddr *)&server_addr, sizeof(server_addr));
        rc = recvfrom(con->sockfd, buf, len, 0, (struct sockaddr *)&server_addr, &addr_len);
    }
    con->servaddr = server_addr;
    
    // modifica pachetul
    data_packet->seq_num = 1;
    data_packet->type |= (~SYN);
    // ultimul send cu ack 1 si seq 1, deja stii adresa la server si ai si salvat-o
    sendto(con->sockfd, buf, len, 0, (struct sockaddr *)&server_addr, sizeof(server_addr));

    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on our connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 0;    
    spec.it_value.tv_nsec = 8000000;    
    spec.it_interval.tv_sec = 0;    
    spec.it_interval.tv_nsec = 8000000;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;


    pthread_mutex_init(&con->con_lock, NULL);
    con->conn_id = cons.size();
    con->max_window_seq = max_window_size;
    con->coada = queue<void*>();
    cons[con->conn_id] = con; 

    DEBUG_PRINT("Connection established!");

    return con->conn_id;
}

void init_sender(int speed, int delay)
{
    pthread_t thread1;
    int ret;

    max_window_size = (speed * delay * 1e3) / MAX_SEGMENT_SIZE / 8 + 1;
    /* Create a thread that will*/
    ret = pthread_create( &thread1, NULL, sender_handler, NULL);
    assert(ret == 0);
}
