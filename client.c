#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <arpa/inet.h>

#define BUF_SIZE 1024
#define PORT 8080

int sock;
pthread_mutex_t print_mutex = PTHREAD_MUTEX_INITIALIZER;

void *receive_messages(void *arg) {
    (void)arg;
    char buffer[BUF_SIZE];
    while (1) {
        int bytes = recv(sock, buffer, sizeof(buffer) - 1, 0);
        if (bytes <= 0) return NULL;
        buffer[bytes] = 0;
        buffer[strcspn(buffer, "\n")] = 0;

        pthread_mutex_lock(&print_mutex);
        if (strncmp(buffer, "INCOMING|", 9) == 0) {
            char *sep = strchr(buffer + 9, '|');
            if (sep) { *sep = 0; printf("\n[Message from %s]: %s\n> ", buffer + 9, sep + 1); }
        } else if (strncmp(buffer, "OK|", 3) == 0) {
            printf("\n[Server]: %s\n> ", buffer + 3);
        } else if (strncmp(buffer, "ERR|", 4) == 0) {
            printf("\n[Error]: %s\n> ", buffer + 4);
        }
        fflush(stdout);
        pthread_mutex_unlock(&print_mutex);
    }
    return NULL;
}

int main(void) {
    struct sockaddr_in serv_addr;
    char buffer[BUF_SIZE], username[64], command[BUF_SIZE];

    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) return 1;
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(PORT);
    inet_pton(AF_INET, "127.0.0.1", &serv_addr.sin_addr);

    if (connect(sock, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) { close(sock); return 1; }

    printf("Connected to server\nEnter username: ");
    fgets(username, sizeof(username), stdin);
    username[strcspn(username, "\n")] = 0;

    snprintf(buffer, sizeof(buffer), "LOGIN|%s\n", username);
    send(sock, buffer, strlen(buffer), 0);

    int bytes = recv(sock, buffer, sizeof(buffer) - 1, 0);
    if (bytes <= 0) { close(sock); return 1; }
    buffer[bytes] = 0;

    if (strncmp(buffer, "ERR|", 4) == 0) { printf("Login failed\n"); close(sock); return 1; }

    printf("Login successful!\nCommands:\n  msg <user> <text>\n  delay <user> <timestamp> <text>\n  logout\n\n> ");
    fflush(stdout);

    pthread_t recv_thread;
    pthread_create(&recv_thread, NULL, receive_messages, NULL);

    while (fgets(command, sizeof(command), stdin)) {
        command[strcspn(command, "\n")] = 0;
        if (strcmp(command, "logout") == 0) {
            send(sock, "LOGOUT\n", 7, 0);
            break;
        } else if (strncmp(command, "msg ", 4) == 0) {
            char *space = strchr(command + 4, ' ');
            if (space) {
                *space = 0;
                snprintf(buffer, sizeof(buffer), "MSG|%s|%s\n", command + 4, space + 1);
                send(sock, buffer, strlen(buffer), 0);
            }
        } else if (strncmp(command, "delay ", 6) == 0) {
            char *sp1 = strchr(command + 6, ' ');
            if (sp1) {
                *sp1 = 0;
                char *sp2 = strchr(sp1 + 1, ' ');
                if (sp2) {
                    *sp2 = 0;
                    snprintf(buffer, sizeof(buffer), "DELAY|%s|%s|%s\n", command + 6, sp1 + 1, sp2 + 1);
                    send(sock, buffer, strlen(buffer), 0);
                }
            }
        }
        printf("> ");
        fflush(stdout);
    }

    close(sock);
    return 0;
}
