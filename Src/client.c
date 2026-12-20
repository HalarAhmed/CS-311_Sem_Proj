#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>
#include <sys/time.h>

#define PORT 8081
#define BUFFER_SIZE 1024
#define MAX_USERNAME 32

// message types
#define MSG_BROADCAST 0
#define MSG_PRIVATE 1
#define MSG_SYSTEM 2
#define MSG_LIST_ROOMS 3
#define MSG_LIST_USERS 4
#define MSG_AUTH 5
#define MSG_AUTH_RESP 6

typedef struct
{
    int type;
    char sender[MAX_USERNAME];
    char receiver[MAX_USERNAME];
    char content[BUFFER_SIZE];
    time_t timestamp;
} ChatMsg;

int sock;
volatile int running = 1;

// colour macros
#define RESET "\033[0m"
#define RED "\033[31m"
#define GREEN "\033[32m"
#define YELLOW "\033[33m"
#define BLUE "\033[34m"
#define MAGENTA "\033[35m"
#define CYAN "\033[36m"
#define BOLD "\033[1m"

// Emoji conversion function
void convert_emojis(char *text)
{
    char result[BUFFER_SIZE * 2];
    char *src = text;
    char *dst = result;

    while (*src && (dst - result) < BUFFER_SIZE - 10)
    {
        // Happy faces
        if (strncmp(src, ":)", 2) == 0)
        {
            strcpy(dst, "😊");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ":D", 2) == 0)
        {
            strcpy(dst, "😀");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ":]", 2) == 0)
        {
            strcpy(dst, "😊");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ":')", 3) == 0)
        {
            strcpy(dst, "😂");
            dst += 4;
            src += 3;
        }

        // Sad faces
        else if (strncmp(src, ":(", 2) == 0)
        {
            strcpy(dst, "😢");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ":'(", 3) == 0)
        {
            strcpy(dst, "😭");
            dst += 4;
            src += 3;
        }
        else if (strncmp(src, ":[", 2) == 0)
        {
            strcpy(dst, "😢");
            dst += 4;
            src += 2;
        }

        // Playful faces
        else if (strncmp(src, ":P", 2) == 0)
        {
            strcpy(dst, "😛");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ":p", 2) == 0)
        {
            strcpy(dst, "😛");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ";)", 2) == 0)
        {
            strcpy(dst, "😉");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ";P", 2) == 0)
        {
            strcpy(dst, "😜");
            dst += 4;
            src += 2;
        }

        // Surprise
        else if (strncmp(src, ":O", 2) == 0)
        {
            strcpy(dst, "😮");
            dst += 4;
            src += 2;
        }
        else if (strncmp(src, ":o", 2) == 0)
        {
            strcpy(dst, "😮");
            dst += 4;
            src += 2;
        }

        // Angry
        else if (strncmp(src, ">:(", 3) == 0)
        {
            strcpy(dst, "😠");
            dst += 4;
            src += 3;
        }
        else if (strncmp(src, ">:[", 3) == 0)
        {
            strcpy(dst, "😠");
            dst += 4;
            src += 3;
        }

        // Cool
        else if (strncmp(src, "B)", 2) == 0)
        {
            strcpy(dst, "😎");
            dst += 4;
            src += 2;
        }

        // Love
        else if (strncmp(src, "<3", 2) == 0)
        {
            strcpy(dst, "❤️");
            dst += 5;
            src += 2;
        }

        // Thumbs up/down
        else if (strncmp(src, "(y)", 3) == 0 || strncmp(src, "(Y)", 3) == 0)
        {
            strcpy(dst, "👍");
            dst += 4;
            src += 3;
        }
        else if (strncmp(src, "(n)", 3) == 0 || strncmp(src, "(N)", 3) == 0)
        {
            strcpy(dst, "👎");
            dst += 4;
            src += 3;
        }

        // Common symbols
        else if (strncmp(src, "(ok)", 4) == 0 || strncmp(src, "(OK)", 4) == 0)
        {
            strcpy(dst, "👌");
            dst += 4;
            src += 4;
        }
        else if (strncmp(src, "(clap)", 6) == 0)
        {
            strcpy(dst, "👏");
            dst += 4;
            src += 6;
        }
        else if (strncmp(src, "(fire)", 6) == 0)
        {
            strcpy(dst, "🔥");
            dst += 4;
            src += 6;
        }
        else if (strncmp(src, "(star)", 6) == 0)
        {
            strcpy(dst, "⭐");
            dst += 4;
            src += 6;
        }
        else if (strncmp(src, "(party)", 7) == 0)
        {
            strcpy(dst, "🎉");
            dst += 4;
            src += 7;
        }
        else if (strncmp(src, "(100)", 5) == 0)
        {
            strcpy(dst, "💯");
            dst += 4;
            src += 5;
        }

        // Shrug
        else if (strncmp(src, "(shrug)", 7) == 0)
        {
            strcpy(dst, "🤷");
            dst += 4;
            src += 7;
        }

        // Regular character - copy as is
        else
        {
            *dst++ = *src++;
        }
    }
    *dst = '\0';
    strcpy(text, result);
}

void *recv_thread(void *arg)
{
    ChatMsg msg;
    while (running)
    {
        memset(&msg, 0, sizeof(msg));
        int n = recv(sock, &msg, sizeof(msg), 0);
        if (n <= 0)
        {
            printf(RED "\n[!] Disconnected from server.\n" RESET);
            running = 0;
            break;
        }

        switch (msg.type)
        {
        case MSG_BROADCAST:
            if (strlen(msg.receiver) > 0)
            {
                printf(GREEN "[%s]" RESET " %s: %s\n",
                       msg.receiver, msg.sender, msg.content);
            }
            else
            {
                printf(GREEN "[General]" RESET " %s: %s\n",
                       msg.sender, msg.content);
            }
            break;

        case MSG_PRIVATE:
            printf(MAGENTA "(PM from %s)" RESET " %s\n",
                   msg.sender, msg.content);
            break;

        case MSG_SYSTEM:
            printf(YELLOW "[SYSTEM] %s\n" RESET, msg.content);
            break;

        case MSG_LIST_ROOMS:
        case MSG_LIST_USERS:
            printf(CYAN "%s\n" RESET, msg.content);
            break;

        default:
            break;
        }
    }
    return NULL;
}

int main()
{
    char server_ip[64];
    printf(CYAN BOLD "=== Linux Chat Client ===\n" RESET);
    printf("Server IP [127.0.0.1]: ");
    fgets(server_ip, sizeof(server_ip), stdin);
    server_ip[strcspn(server_ip, "\n")] = 0;
    if (strlen(server_ip) == 0)
        strcpy(server_ip, "127.0.0.1");

    sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0)
    {
        perror("Socket creation failed");
        return 1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(PORT);
    addr.sin_addr.s_addr = inet_addr(server_ip);

    if (addr.sin_addr.s_addr == INADDR_NONE)
    {
        printf(RED "Invalid IP address.\n" RESET);
        close(sock);
        return 1;
    }

    printf("Connecting to %s:%d...\n", server_ip, PORT);
    if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0)
    {
        printf(RED "Connection failed: %s\n" RESET, strerror(errno));
        close(sock);
        return 1;
    }

    // Authentication with validation
    char user[MAX_USERNAME], user_pass[32];
    printf("Username: ");
    fgets(user, sizeof(user), stdin);
    user[strcspn(user, "\n")] = 0;

    if (strlen(user) == 0)
    {
        printf(RED "Username cannot be empty.\n" RESET);
        close(sock);
        return 1;
    }

    printf("Password: ");
    fgets(user_pass, sizeof(user_pass), stdin);
    user_pass[strcspn(user_pass, "\n")] = 0;

    if (strlen(user_pass) == 0)
    {
        printf(RED "Password cannot be empty.\n" RESET);
        close(sock);
        return 1;
    }

    ChatMsg msg;
    memset(&msg, 0, sizeof(msg));
    msg.type = MSG_AUTH;
    snprintf(msg.content, BUFFER_SIZE, "%s %s", user, user_pass);

    if (send(sock, &msg, sizeof(msg), 0) < 0)
    {
        printf(RED "Failed to send authentication.\n" RESET);
        close(sock);
        return 1;
    }

    // Wait for authentication response with timeout
    memset(&msg, 0, sizeof(msg));
    struct timeval tv;
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    int n = recv(sock, &msg, sizeof(msg), 0);
    if (n <= 0)
    {
        printf(RED "Authentication timeout. No response from server.\n" RESET);
        close(sock);
        return 1;
    }

    if (msg.type != MSG_AUTH_RESP)
    {
        printf(RED "Unexpected response from server.\n" RESET);
        close(sock);
        return 1;
    }

    if (strcmp(msg.content, "SUCCESS") != 0)
    {
        if (strcmp(msg.content, "SERVER_FULL") == 0)
        {
            printf(RED "Server is full. Please try again later.\n" RESET);
        }
        else
        {
            printf(RED "Authentication failed" RESET);
            if (msg.content[0] != '\0')
            {
                printf(": %s", msg.content);
            }
            printf("\n");
        }
        close(sock);
        return 1;
    }

    // Reset socket to blocking mode for normal operation
    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    printf(GREEN "Connected! You are in room 'General'.\n" RESET);
    printf("Type " YELLOW "/help" RESET " for commands.\n");
    printf(CYAN "Emoji shortcuts: :), :D, :(, :P, ;), <3, (y), (n), (fire), (party) and more!\n" RESET);

    pthread_t tid;
    if (pthread_create(&tid, NULL, recv_thread, NULL) != 0)
    {
        printf(RED "Failed to create receive thread.\n" RESET);
        close(sock);
        return 1;
    }

    char input[BUFFER_SIZE];
    while (running)
    {
        printf(BLUE "> " RESET);
        fflush(stdout);

        if (fgets(input, sizeof(input), stdin) == NULL)
            break;

        input[strcspn(input, "\n")] = 0;

        if (strlen(input) == 0)
            continue;

        // Convert emoji shortcuts
        convert_emojis(input);

        // Local commands first
        if (strcmp(input, "/quit") == 0)
        {
            running = 0;
            memset(&msg, 0, sizeof(msg));
            msg.type = MSG_SYSTEM;
            strcpy(msg.content, "/leave");
            send(sock, &msg, sizeof(msg), 0);
            break;
        }
        else if (strcmp(input, "/help") == 0)
        {
            printf(CYAN "\n========================================\n" RESET);
            printf(CYAN BOLD "Available Commands:\n" RESET);
            printf(YELLOW "  /msg <user> <text>" RESET "  - Send private message\n");
            printf(YELLOW "  /join <room>" RESET "        - Join a chat room\n");
            printf(YELLOW "  /create <room>" RESET "      - Create a new room\n");
            printf(YELLOW "  /rooms" RESET "              - List available rooms\n");
            printf(YELLOW "  /users" RESET "              - List online users\n");
            printf(YELLOW "  /leave" RESET "              - Leave current room\n");
            printf(YELLOW "  /help" RESET "               - Show this help\n");
            printf(YELLOW "  /quit" RESET "               - Exit the chat\n");
            printf(CYAN "\nEmoji Shortcuts:\n" RESET);
            printf(GREEN "  :)" RESET " = 😊  " GREEN ":D" RESET " = 😀  " GREEN ":(" RESET " = 😢  " GREEN ":P" RESET " = 😛\n");
            printf(GREEN "  ;)" RESET " = 😉  " GREEN ":O" RESET " = 😮  " GREEN "<3" RESET " = ❤️  " GREEN "(y)" RESET " = 👍\n");
            printf(GREEN "  (fire)" RESET " = 🔥  " GREEN "(party)" RESET " = 🎉  " GREEN "(clap)" RESET " = 👏\n");
            printf(CYAN "========================================\n" RESET);
            continue;
        }

        // Build message
        memset(&msg, 0, sizeof(msg));
        if (input[0] == '/')
        {
            if (strncmp(input, "/msg ", 5) == 0)
            {
                char *rest = input + 5;
                char *target = strtok(rest, " ");
                char *text = strtok(NULL, "\n");

                if (target && text && strlen(target) > 0 && strlen(text) > 0)
                {
                    msg.type = MSG_PRIVATE;
                    strcpy(msg.receiver, target);
                    strcpy(msg.content, text);
                    printf(MAGENTA "(PM to %s) %s\n" RESET, target, text);
                }
                else
                {
                    printf(RED "Usage: /msg <username> <message>\n" RESET);
                    continue;
                }
            }
            else if (strncmp(input, "/join ", 6) == 0)
            {
                char *room = input + 6;
                if (strlen(room) > 0)
                {
                    msg.type = MSG_SYSTEM;
                    snprintf(msg.content, BUFFER_SIZE, "/join %s", room);
                    printf(YELLOW "Joining room '%s'...\n" RESET, room);
                }
                else
                {
                    printf(RED "Usage: /join <room_name>\n" RESET);
                    continue;
                }
            }
            else if (strncmp(input, "/create ", 8) == 0)
            {
                char *room = input + 8;
                if (strlen(room) > 0)
                {
                    msg.type = MSG_SYSTEM;
                    snprintf(msg.content, BUFFER_SIZE, "/create %s", room);
                    printf(YELLOW "Creating room '%s'...\n" RESET, room);
                }
                else
                {
                    printf(RED "Usage: /create <room_name>\n" RESET);
                    continue;
                }
            }
            else if (strcmp(input, "/rooms") == 0)
            {
                msg.type = MSG_LIST_ROOMS;
            }
            else if (strcmp(input, "/users") == 0)
            {
                msg.type = MSG_LIST_USERS;
            }
            else if (strcmp(input, "/leave") == 0)
            {
                msg.type = MSG_SYSTEM;
                strcpy(msg.content, "/leave");
                printf(YELLOW "Leaving current room...\n" RESET);
            }
            else
            {
                printf(RED "Unknown command. Type /help for available commands.\n" RESET);
                continue;
            }
        }
        else
        {
            msg.type = MSG_BROADCAST;
            strcpy(msg.content, input);
        }

        if (send(sock, &msg, sizeof(msg), 0) < 0)
        {
            printf(RED "Failed to send message. Connection may be lost.\n" RESET);
            running = 0;
            break;
        }
    }

    // Cleanup
    running = 0;
    close(sock);
    pthread_cancel(tid);
    pthread_join(tid, NULL);
    printf(YELLOW "\nGoodbye!\n" RESET);
    return 0;
}