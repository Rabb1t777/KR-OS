#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <arpa/inet.h>

#define BUFFER_SIZE 1024
#define PORT 8080

int sock;
pthread_mutex_t print_mutex = PTHREAD_MUTEX_INITIALIZER;

void *receive_messages(void *arg) {
    (void)arg;
    char buffer[BUFFER_SIZE];
    while (1) {
        int bytes_read = recv(sock, buffer, sizeof(buffer) - 1, 0);
        if (bytes_read <= 0) {
            pthread_mutex_lock(&print_mutex);
            printf("\n[Server disconnected]\n");
            fflush(stdout);
            pthread_mutex_unlock(&print_mutex);
            return NULL;
        }
        buffer[bytes_read] = 0;
        buffer[strcspn(buffer, "\r\n")] = 0;

        pthread_mutex_lock(&print_mutex);
        if (strncmp(buffer, "INCOMING|", 9) == 0) {
            char *from = buffer + 9;
            char *sep = strchr(from, '|');
            if (sep) {
                *sep = 0;
                printf("\n[Message from %s]: %s\n> ", from, sep + 1);
            } else {
                printf("\n[Message]: %s\n> ", from);
            }
        } else if (strncmp(buffer, "OK|", 3) == 0) {
            printf("\n[Server]: %s\n> ", buffer + 3);
        } else if (strncmp(buffer, "ERR|", 4) == 0) {
            printf("\n[Error]: %s\n> ", buffer + 4);
        } else {
            printf("\n[Server]: %s\n> ", buffer);
        }
        fflush(stdout);
        pthread_mutex_unlock(&print_mutex);
    }
    return NULL;
}

void send_line(const char *text) {
    char buffer[BUFFER_SIZE];
    snprintf(buffer, sizeof(buffer), "%s\n", text);
    send(sock, buffer, strlen(buffer), 0);
}

int main(void) {
    struct sockaddr_in serv_addr;
    char buffer[BUFFER_SIZE];
    char username[64];
    char command[BUFFER_SIZE];

    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        printf("Socket creation error\n");
        return 1;
    }

    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(PORT);

    if (inet_pton(AF_INET, "127.0.0.1", &serv_addr.sin_addr) <= 0) {
        printf("Invalid address\n");
        close(sock);
        return 1;
    }

    if (connect(sock, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        printf("Connection failed\n");
        close(sock);
        return 1;
    }

    printf("Connected to server\n");
    printf("Enter username: ");
    fflush(stdout);
    if (!fgets(username, sizeof(username), stdin)) {
        close(sock);
        return 1;
    }
    username[strcspn(username, "\r\n")] = 0;

    snprintf(buffer, sizeof(buffer), "LOGIN|%s", username);
    send_line(buffer);

    int bytes = recv(sock, buffer, sizeof(buffer) - 1, 0);
    if (bytes <= 0) {
        printf("Server closed connection\n");
        close(sock);
        return 1;
    }
    buffer[bytes] = 0;
    buffer[strcspn(buffer, "\r\n")] = 0;

    if (strncmp(buffer, "ERR|", 4) == 0) {
        printf("Login failed: %s\n", buffer + 4);
        close(sock);
        return 1;
    }

    printf("Login successful!\n");
    printf("Commands:\n");
    printf("  msg <username> <message>                   - send message\n");
    printf("  delay <username> <unix_timestamp> <text>   - send delayed message\n");
    printf("  logout                                     - disconnect\n\n");

    pthread_t receive_thread;
    if (pthread_create(&receive_thread, NULL, receive_messages, NULL) != 0) {
        printf("Failed to start receive thread\n");
        close(sock);
        return 1;
    }

    printf("> ");
    fflush(stdout);

    while (fgets(command, sizeof(command), stdin)) {
        command[strcspn(command, "\r\n")] = 0;

        if (command[0] == 0) {
            printf("> ");
            fflush(stdout);
            continue;
        }

        if (strcmp(command, "logout") == 0) {
            send_line("LOGOUT");
            break;
        } else if (strncmp(command, "msg ", 4) == 0) {
            char *rest = command + 4;
            char *space = strchr(rest, ' ');
            if (!space || space == rest || *(space + 1) == 0) {
                printf("Usage: msg <username> <message>\n");
            } else {
                *space = 0;
                snprintf(buffer, sizeof(buffer), "MSG|%s|%s", rest, space + 1);
                send_line(buffer);
            }
        } else if (strncmp(command, "delay ", 6) == 0) {
            char *rest = command + 6;
            char *sp1 = strchr(rest, ' ');
            if (!sp1 || sp1 == rest) {
                printf("Usage: delay <username> <unix_timestamp> <message>\n");
            } else {
                *sp1 = 0;
                char *p2 = sp1 + 1;
                char *sp2 = strchr(p2, ' ');
                if (!sp2 || sp2 == p2 || *(sp2 + 1) == 0) {
                    printf("Usage: delay <username> <unix_timestamp> <message>\n");
                } else {
                    *sp2 = 0;
                    snprintf(buffer, sizeof(buffer), "DELAY|%s|%s|%s", rest, p2, sp2 + 1);
                    send_line(buffer);
                }
            }
        } else {
            printf("Unknown command\n");
        }

        printf("> ");
        fflush(stdout);
    }

    close(sock);
    return 0;
}
