#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>
#include <signal.h>

#define MAX_CLIENTS 100
#define BUF_SIZE 1024
#define PORT 8080
#define QUEUE_FILE "delayed_queue.txt"

typedef struct { int socket; char username[64]; int active; } Client;
typedef struct { char from[BUF_SIZE]; char to[BUF_SIZE]; time_t send_time; char message[BUF_SIZE]; } DelayedMessage;

Client clients[MAX_CLIENTS];
pthread_mutex_t clients_mutex = PTHREAD_MUTEX_INITIALIZER;
DelayedMessage *delayed_queue = NULL;
int delayed_count = 0;
pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t queue_cond = PTHREAD_COND_INITIALIZER;

void save_queue(void) {
    FILE *f = fopen(QUEUE_FILE, "w");
    if (!f) return;
    for (int i = 0; i < delayed_count; i++)
        fprintf(f, "%s|%s|%ld|%s\n", delayed_queue[i].from, delayed_queue[i].to,
                (long)delayed_queue[i].send_time, delayed_queue[i].message);
    fclose(f);
}

void load_queue(void) {
    FILE *f = fopen(QUEUE_FILE, "r");
    if (!f) return;
    char line[BUF_SIZE * 4];
    while (fgets(line, sizeof(line), f)) {
        line[strcspn(line, "\n")] = 0;
        char *p1 = strchr(line, '|');
        if (!p1) continue;
        *p1 = 0;
        char *p2 = strchr(p1 + 1, '|');
        if (!p2) continue;
        *p2 = 0;
        char *p3 = strchr(p2 + 1, '|');
        if (!p3) continue;
        *p3 = 0;
        DelayedMessage *temp = realloc(delayed_queue, (delayed_count + 1) * sizeof(DelayedMessage));
        if (!temp) continue;
        delayed_queue = temp;
        DelayedMessage *m = &delayed_queue[delayed_count];
        strncpy(m->from, line, sizeof(m->from) - 1); m->from[sizeof(m->from)-1] = 0;
        strncpy(m->to, p1 + 1, sizeof(m->to) - 1); m->to[sizeof(m->to)-1] = 0;
        m->send_time = (time_t)atol(p2 + 1);
        strncpy(m->message, p3 + 1, sizeof(m->message) - 1); m->message[sizeof(m->message)-1] = 0;
        delayed_count++;
    }
    fclose(f);
}

int find_client(const char *username) {
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (clients[i].active && strcmp(clients[i].username, username) == 0) return i;
    return -1;
}

void *scheduler_thread(void *arg) {
    (void)arg;
    while (1) {
        pthread_mutex_lock(&queue_mutex);
        if (delayed_count == 0) {
            pthread_cond_wait(&queue_cond, &queue_mutex);
            pthread_mutex_unlock(&queue_mutex);
            continue;
        }
        time_t now = time(NULL);
        int earliest = 0;
        for (int i = 1; i < delayed_count; i++)
            if (delayed_queue[i].send_time < delayed_queue[earliest].send_time) earliest = i;
        
        if (delayed_queue[earliest].send_time <= now) {
            char response[BUF_SIZE * 3];
            snprintf(response, sizeof(response), "INCOMING|%s|%s\n",
                    delayed_queue[earliest].from, delayed_queue[earliest].message);
            
            pthread_mutex_lock(&clients_mutex);
            int idx = find_client(delayed_queue[earliest].to);
            if (idx >= 0) {
                send(clients[idx].socket, response, strlen(response), MSG_NOSIGNAL);
                printf("[SERVER] Delivered delayed message to '%s'\n", delayed_queue[earliest].to);
            }
            pthread_mutex_unlock(&clients_mutex);
            
            for (int i = earliest; i < delayed_count - 1; i++) delayed_queue[i] = delayed_queue[i + 1];
            delayed_count--;
            if (delayed_count == 0) { free(delayed_queue); delayed_queue = NULL; }
            save_queue();
            pthread_mutex_unlock(&queue_mutex);
        } else {
            struct timespec ts = { .tv_sec = delayed_queue[earliest].send_time, .tv_nsec = 0 };
            pthread_cond_timedwait(&queue_cond, &queue_mutex, &ts);
            pthread_mutex_unlock(&queue_mutex);
        }
    }
}

void *client_handler(void *arg) {
    int client_socket = *(int *)arg;
    free(arg);
    int client_index = -1;
    char buffer[BUF_SIZE], username[64] = {0};
    
    int bytes = recv(client_socket, buffer, sizeof(buffer) - 1, 0);
    if (bytes <= 0) { close(client_socket); return NULL; }
    buffer[bytes] = 0;
    buffer[strcspn(buffer, "\n")] = 0;
    buffer[strcspn(buffer, "\r")] = 0;
    
    if (strncmp(buffer, "LOGIN|", 6) != 0) { close(client_socket); return NULL; }
    strncpy(username, buffer + 6, sizeof(username) - 1);
    username[sizeof(username)-1] = 0;
    
    pthread_mutex_lock(&clients_mutex);
    if (find_client(username) >= 0) {
        pthread_mutex_unlock(&clients_mutex);
        send(client_socket, "ERR|Username taken\n", 20, MSG_NOSIGNAL);
        close(client_socket);
        return NULL;
    }
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!clients[i].active) {
            client_index = i;
            clients[i].socket = client_socket;
            strncpy(clients[i].username, username, 63);
            clients[i].username[63] = 0;
            clients[i].active = 1;
            break;
        }
    }
    pthread_mutex_unlock(&clients_mutex);
    
    if (client_index < 0) {
        send(client_socket, "ERR|Server full\n", 16, MSG_NOSIGNAL);
        close(client_socket);
        return NULL;
    }
    
    send(client_socket, "OK|Login successful\n", 21, MSG_NOSIGNAL);
    printf("[SERVER] Client '%s' logged in\n", username);
    
    while (1) {
        bytes = recv(client_socket, buffer, sizeof(buffer) - 1, 0);
        if (bytes <= 0) break;
        buffer[bytes] = 0;
        buffer[strcspn(buffer, "\n")] = 0;
        buffer[strcspn(buffer, "\r")] = 0;
        
        if (strncmp(buffer, "MSG|", 4) == 0) {
            char *sep = strchr(buffer + 4, '|');
            if (!sep) continue;
            *sep = 0;
            char *to_user = buffer + 4;
            char *message = sep + 1;
            
            pthread_mutex_lock(&clients_mutex);
            int idx = find_client(to_user);
            if (idx >= 0) {
                char response[BUF_SIZE * 2];
                snprintf(response, sizeof(response), "INCOMING|%s|%s\n", username, message);
                send(clients[idx].socket, response, strlen(response), MSG_NOSIGNAL);
                printf("[SERVER] Message from '%s' to '%s'\n", username, to_user);
                send(client_socket, "OK|Message sent\n", 16, MSG_NOSIGNAL);
            } else {
                send(client_socket, "ERR|User not found\n", 19, MSG_NOSIGNAL);
            }
            pthread_mutex_unlock(&clients_mutex);
            
        } else if (strncmp(buffer, "DELAY|", 6) == 0) {
            char *sep1 = strchr(buffer + 6, '|');
            if (!sep1) continue;
            *sep1 = 0;
            char *to_user = buffer + 6;
            char *sep2 = strchr(sep1 + 1, '|');
            if (!sep2) continue;
            *sep2 = 0;
            char *time_str = sep1 + 1;
            char *message = sep2 + 1;
            
            pthread_mutex_lock(&queue_mutex);
            DelayedMessage *temp = realloc(delayed_queue, (delayed_count + 1) * sizeof(DelayedMessage));
            if (temp) {
                delayed_queue = temp;
                strncpy(delayed_queue[delayed_count].from, username, BUF_SIZE-1);
                delayed_queue[delayed_count].from[BUF_SIZE-1] = 0;
                strncpy(delayed_queue[delayed_count].to, to_user, BUF_SIZE-1);
                delayed_queue[delayed_count].to[BUF_SIZE-1] = 0;
                delayed_queue[delayed_count].send_time = (time_t)atol(time_str);
                strncpy(delayed_queue[delayed_count].message, message, BUF_SIZE-1);
                delayed_queue[delayed_count].message[BUF_SIZE-1] = 0;
                delayed_count++;
                save_queue();
                pthread_cond_signal(&queue_cond);
                send(client_socket, "OK|Delayed message scheduled\n", 30, MSG_NOSIGNAL);
                printf("[SERVER] Delayed message scheduled for '%s'\n", to_user);
            }
            pthread_mutex_unlock(&queue_mutex);
            
        } else if (strcmp(buffer, "LOGOUT") == 0) {
            break;
        }
    }
    
    pthread_mutex_lock(&clients_mutex);
    if (client_index >= 0) { clients[client_index].active = 0; close(client_socket); }
    pthread_mutex_unlock(&clients_mutex);
    printf("[SERVER] Client '%s' disconnected\n", username);
    return NULL;
}

int main(void) {
    signal(SIGPIPE, SIG_IGN);
    
    int server_socket, new_socket;
    struct sockaddr_in address;
    socklen_t addrlen = sizeof(address);
    
    for (int i = 0; i < MAX_CLIENTS; i++) clients[i].active = 0;
    load_queue();
    
    if ((server_socket = socket(AF_INET, SOCK_STREAM, 0)) < 0) { perror("Socket"); return 1; }
    int opt = 1;
    setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(PORT);
    
    if (bind(server_socket, (struct sockaddr *)&address, sizeof(address)) < 0) { perror("Bind"); return 1; }
    if (listen(server_socket, 10) < 0) { perror("Listen"); return 1; }
    printf("Server started on port %d\n", PORT);
    
    pthread_t scheduler_tid;
    pthread_create(&scheduler_tid, NULL, scheduler_thread, NULL);
    pthread_detach(scheduler_tid);
    
    while (1) {
        if ((new_socket = accept(server_socket, (struct sockaddr *)&address, &addrlen)) < 0) continue;
        pthread_t thread_id;
        int *client_sock = malloc(sizeof(int));
        *client_sock = new_socket;
        if (pthread_create(&thread_id, NULL, client_handler, client_sock) == 0)
            pthread_detach(thread_id);
        else { close(new_socket); free(client_sock); }
    }
    return 0;
}
