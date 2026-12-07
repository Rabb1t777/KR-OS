#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>

#define MAX_CLIENTS 100
#define BUFFER_SIZE 1024
#define PORT 8080
#define QUEUE_FILE "delayed_queue.txt"

typedef struct {
    int socket;
    char username[64];
    int active;
} Client;

typedef struct {
    char from[BUFFER_SIZE];
    char to[BUFFER_SIZE];
    time_t send_time;
    char message[BUFFER_SIZE];
} DelayedMessage;

Client clients[MAX_CLIENTS];
pthread_mutex_t clients_mutex = PTHREAD_MUTEX_INITIALIZER;

DelayedMessage *delayed_queue = NULL;
int delayed_count = 0;
pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t queue_cond = PTHREAD_COND_INITIALIZER;

pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;

#define LOG(fmt, ...) do { \
    pthread_mutex_lock(&log_mutex); \
    printf("[LOG] " fmt "\n", ##__VA_ARGS__); \
    fflush(stdout); \
    pthread_mutex_unlock(&log_mutex); \
} while (0)

void save_queue_to_file(void) {
    FILE *f = fopen(QUEUE_FILE, "w");
    if (!f) return;
    for (int i = 0; i < delayed_count; i++) {
        fprintf(f, "%s|%s|%ld|%s\n",
                delayed_queue[i].from,
                delayed_queue[i].to,
                (long)delayed_queue[i].send_time,
                delayed_queue[i].message);
    }
    fclose(f);
}

void load_queue_from_file(void) {
    FILE *f = fopen(QUEUE_FILE, "r");
    if (!f) return;
    char line[BUFFER_SIZE * 4];
    while (fgets(line, sizeof(line), f)) {
        line[strcspn(line, "\r\n")] = 0;
        if (strlen(line) == 0) continue;
        char *sep1 = strchr(line, '|');
        if (!sep1) continue;
        *sep1 = 0;
        char *to = sep1 + 1;
        char *sep2 = strchr(to, '|');
        if (!sep2) continue;
        *sep2 = 0;
        char *ts = sep2 + 1;
        char *sep3 = strchr(ts, '|');
        if (!sep3) continue;
        *sep3 = 0;
        char *msg = sep3 + 1;
        DelayedMessage *temp = realloc(delayed_queue, (delayed_count + 1) * sizeof(DelayedMessage));
        if (!temp) continue;
        delayed_queue = temp;
        DelayedMessage *m = &delayed_queue[delayed_count];
	strncpy(m->from, line, sizeof(m->from) - 1);
	m->from[sizeof(m->from) - 1] = 0;
	strncpy(m->to, to, sizeof(m->to) - 1);
	m->to[sizeof(m->to) - 1] = 0;
	strncpy(m->message, msg, sizeof(m->message) - 1);
	m->message[sizeof(m->message) - 1] = 0;
        delayed_count++;
    }
    fclose(f);
    LOG("Loaded %d delayed messages from file", delayed_count);
}

void remove_from_queue(int index) {
    for (int i = index; i < delayed_count - 1; i++) {
        delayed_queue[i] = delayed_queue[i + 1];
    }
    delayed_count--;
    if (delayed_count == 0) {
        free(delayed_queue);
        delayed_queue = NULL;
    }
    save_queue_to_file();
}

int find_client(const char *username) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i].active && strcmp(clients[i].username, username) == 0) {
            return i;
        }
    }
    return -1;
}

void send_to_client(int client_index, const char *message) {
    if (clients[client_index].active) {
        send(clients[client_index].socket, message, strlen(message), 0);
    }
}

void send_err(int client_socket, const char *text) {
    char buf[BUFFER_SIZE];
    snprintf(buf, sizeof(buf), "ERR|%s\n", text);
    send(client_socket, buf, strlen(buf), 0);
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
        for (int i = 1; i < delayed_count; i++) {
            if (delayed_queue[i].send_time < delayed_queue[earliest].send_time) {
                earliest = i;
            }
        }
        if (delayed_queue[earliest].send_time <= now) {
            char response[BUFFER_SIZE * 3];
            snprintf(response, sizeof(response), "INCOMING|%s|%s\n",
                     delayed_queue[earliest].from,
                     delayed_queue[earliest].message);
            pthread_mutex_lock(&clients_mutex);
            int client_idx = find_client(delayed_queue[earliest].to);
            if (client_idx >= 0) {
                send_to_client(client_idx, response);
                LOG("Delivered delayed message from '%s' to '%s': %s",
                    delayed_queue[earliest].from,
                    delayed_queue[earliest].to,
                    delayed_queue[earliest].message);
            } else {
                LOG("Delayed message for '%s' not delivered: user offline",
                    delayed_queue[earliest].to);
            }
            pthread_mutex_unlock(&clients_mutex);
            remove_from_queue(earliest);
            pthread_mutex_unlock(&queue_mutex);
        } else {
            struct timespec ts;
            ts.tv_sec = delayed_queue[earliest].send_time;
            ts.tv_nsec = 0;
            pthread_cond_timedwait(&queue_cond, &queue_mutex, &ts);
            pthread_mutex_unlock(&queue_mutex);
        }
    }
    return NULL;
}

void *client_handler(void *arg) {
    int client_socket = *(int *)arg;
    free(arg);
    int client_index = -1;
    char buffer[BUFFER_SIZE];
    char username[64] = {0};

    int bytes_read = recv(client_socket, buffer, sizeof(buffer) - 1, 0);
    if (bytes_read <= 0) {
        LOG("Connection closed before login (socket=%d)", client_socket);
        close(client_socket);
        return NULL;
    }
    buffer[bytes_read] = 0;
    buffer[strcspn(buffer, "\r\n")] = 0;

    if (strncmp(buffer, "LOGIN|", 6) != 0) {
        send_err(client_socket, "Invalid login format");
        close(client_socket);
        return NULL;
    }
    snprintf(username, sizeof(username), "%s", buffer + 6);

    pthread_mutex_lock(&clients_mutex);
    if (find_client(username) >= 0) {
        pthread_mutex_unlock(&clients_mutex);
        send_err(client_socket, "Username already taken");
        LOG("Login failed for '%s': username taken", username);
        close(client_socket);
        return NULL;
    }
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!clients[i].active) {
            client_index = i;
            clients[i].socket = client_socket;
            snprintf(clients[i].username, sizeof(clients[i].username), "%s", username);
            clients[i].active = 1;
            break;
        }
    }
    pthread_mutex_unlock(&clients_mutex);

    if (client_index < 0) {
        send_err(client_socket, "Server full");
        LOG("Login failed for '%s': server full", username);
        close(client_socket);
        return NULL;
    }

    send(client_socket, "OK|Login successful\n", strlen("OK|Login successful\n"), 0);
    LOG("Client '%s' logged in (socket=%d)", username, client_socket);

    while (1) {
        bytes_read = recv(client_socket, buffer, sizeof(buffer) - 1, 0);
        if (bytes_read <= 0) break;
        buffer[bytes_read] = 0;
        buffer[strcspn(buffer, "\r\n")] = 0;

        if (strncmp(buffer, "MSG|", 4) == 0) {
            char *rest = buffer + 4;
            char *sep = strchr(rest, '|');
            if (!sep || rest == sep || *(sep + 1) == 0) {
                send_err(client_socket, "Invalid message format");
                continue;
            }
            *sep = 0;
            char *to_user = rest;
            char *message = sep + 1;

            pthread_mutex_lock(&clients_mutex);
            int target_idx = find_client(to_user);
            if (target_idx >= 0) {
                char response[BUFFER_SIZE * 2];
                snprintf(response, sizeof(response), "INCOMING|%s|%s\n", username, message);
                send_to_client(target_idx, response);
                send(client_socket, "OK|Message sent\n", strlen("OK|Message sent\n"), 0);
                LOG("Message from '%s' to '%s': %s", username, to_user, message);
            } else {
                send_err(client_socket, "User not found");
                LOG("Message from '%s' to '%s' failed: user not found", username, to_user);
            }
            pthread_mutex_unlock(&clients_mutex);

        } else if (strncmp(buffer, "DELAY|", 6) == 0) {
            char *rest = buffer + 6;
            char *sep1 = strchr(rest, '|');
            if (!sep1 || rest == sep1) {
                send_err(client_socket, "Invalid delay format");
                continue;
            }
            *sep1 = 0;
            char *to_user = rest;
            char *p2 = sep1 + 1;
            char *sep2 = strchr(p2, '|');
            if (!sep2 || p2 == sep2 || *(sep2 + 1) == 0) {
                send_err(client_socket, "Invalid delay format");
                continue;
            }
            *sep2 = 0;
            char *time_str = p2;
            char *message = sep2 + 1;
            time_t send_time = (time_t)atol(time_str);

            pthread_mutex_lock(&queue_mutex);
            DelayedMessage *temp = realloc(delayed_queue, (delayed_count + 1) * sizeof(DelayedMessage));
            if (temp) {
                delayed_queue = temp;
                DelayedMessage *m = &delayed_queue[delayed_count];
                snprintf(m->from, sizeof(m->from), "%s", username);
                snprintf(m->to, sizeof(m->to), "%s", to_user);
                m->send_time = send_time;
                snprintf(m->message, sizeof(m->message), "%s", message);
                delayed_count++;
                save_queue_to_file();
                pthread_cond_signal(&queue_cond);
                pthread_mutex_unlock(&queue_mutex);
                send(client_socket, "OK|Delayed message scheduled\n", strlen("OK|Delayed message scheduled\n"), 0);
                LOG("Delayed message from '%s' to '%s' at %ld: %s", username, to_user, (long)send_time, message);
            } else {
                pthread_mutex_unlock(&queue_mutex);
                send_err(client_socket, "Failed to schedule message");
            }

        } else if (strcmp(buffer, "LOGOUT") == 0) {
            LOG("Client '%s' sent LOGOUT", username);
            break;
        } else {
            send_err(client_socket, "Unknown command");
        }
    }

    pthread_mutex_lock(&clients_mutex);
    if (client_index >= 0) {
        clients[client_index].active = 0;
        close(client_socket);
    }
    pthread_mutex_unlock(&clients_mutex);

    LOG("Client '%s' disconnected (socket=%d)", username, client_socket);
    return NULL;
}

int main(void) {
    int server_socket, new_socket;
    struct sockaddr_in address;
    socklen_t addrlen = sizeof(address);

    for (int i = 0; i < MAX_CLIENTS; i++) {
        clients[i].active = 0;
    }

    load_queue_from_file();

    if ((server_socket = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Socket failed");
        return EXIT_FAILURE;
    }

    int opt = 1;
    setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(PORT);

    if (bind(server_socket, (struct sockaddr *)&address, sizeof(address)) < 0) {
        perror("Bind failed");
        return EXIT_FAILURE;
    }

    if (listen(server_socket, 10) < 0) {
        perror("Listen failed");
        return EXIT_FAILURE;
    }

    printf("Server started on port %d\n", PORT);
    fflush(stdout);

    pthread_t scheduler_tid;
    pthread_create(&scheduler_tid, NULL, scheduler_thread, NULL);
    pthread_detach(scheduler_tid);

    while (1) {
        new_socket = accept(server_socket, (struct sockaddr *)&address, &addrlen);
        if (new_socket < 0) {
            perror("Accept failed");
            continue;
        }
        LOG("New connection accepted (socket=%d)", new_socket);
        pthread_t thread_id;
        int *client_sock = malloc(sizeof(int));
        *client_sock = new_socket;
        if (pthread_create(&thread_id, NULL, client_handler, client_sock) != 0) {
            perror("Thread creation failed");
            close(new_socket);
            free(client_sock);
        } else {
            pthread_detach(thread_id);
        }
    }

    close(server_socket);
    return 0;
}
