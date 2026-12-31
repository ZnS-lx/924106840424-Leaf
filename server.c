#define _GNU_SOURCE
#include <sys/epoll.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <pthread.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#include "leaf.h"
#define CMD_LEN 128
#define LISTEN_EVENT (-1)
#define EXIT_EVENT (-2)

struct client
{
    int fd,used,number;
    char text[CMD_LEN];
};

static struct client pool[MAX_CONN];
static int ep,serial;
static time_t start[MAX_CONN];
static int jobs[MAX_CONN],head,count,stopping,active;
static pthread_mutex_t lock=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ready=PTHREAD_COND_INITIALIZER;

static int add_event(int fd,int key)
{
    struct epoll_event e={0};
    e.events=EPOLLIN;
    e.data.fd=key;
    return epoll_ctl(ep,EPOLL_CTL_ADD,fd,&e);
}

static int add_conn(int fd)
{
    pthread_mutex_lock(&lock);
    int i;
    for(i=0;i<MAX_CONN;i++){
        if(pool[i].fd==-1)
            break;
    }
    if(i<MAX_CONN){
        pool[i].fd=fd;
        pool[i].used=0;
        pool[i].number=++serial;
        start[i]=0;
        active++;
    }
    pthread_mutex_unlock(&lock);
    return i;
}

static void close_conn(int i)
{
    pthread_mutex_lock(&lock);
    close(pool[i].fd);
    pool[i].fd=-1;
    active--;
    pthread_mutex_unlock(&lock);
}

static void enqueue(int i)
{
    pthread_mutex_lock(&lock);
    jobs[(head+count)%MAX_CONN]=i;
    count++;
    pthread_cond_signal(&ready);
    pthread_mutex_unlock(&lock);
}

static void send_note(int fd,const char *name)
{
    int i;
    for(i=0;i<NOTE_NUM;i++){
        if(strcmp(name,notes[i].name)==0)
            break;
    }
    if(i==NOTE_NUM){
        dprintf(fd,"ERR denied\n");
        return;
    }

    char path[64];
    struct stat st;
    snprintf(path,sizeof(path),"share/%s",notes[i].name);
    int filefd=open(path,O_RDONLY|O_NOFOLLOW|O_NONBLOCK);
    if(filefd<0){
        dprintf(fd,"ERR unavailable\n");
        return;
    }
    if(fstat(filefd,&st)<0||!S_ISREG(st.st_mode)){
        dprintf(fd,"ERR unavailable\n");
        close(filefd);
        return;
    }

    off_t pos=0;
    dprintf(fd,"DATA %lld %s\n",(long long)st.st_size,name);
    while(pos<st.st_size){
        ssize_t n=sendfile(fd,filefd,&pos,st.st_size-pos);
        if(n<0&&errno==EINTR)
            continue;
        if(n<=0){
            shutdown(fd,SHUT_RDWR);
            break;
        }
    }
    close(filefd);
}

static void handle_request(struct client *c,int id)
{
    int fd=c->fd;
    char *cmd=c->text;
    pthread_mutex_lock(&lock);
    int n=active,waiting=count;
    pthread_mutex_unlock(&lock);

    dprintf(fd,"tcp=%d pid=%d worker=%d active=%d/%d queued=%d\n",
            c->number,(int)getpid(),id,n,MAX_CONN,waiting);
    if(strcmp(cmd,"LIST")==0){
        for(int i=0;i<NOTE_NUM;i++)
            dprintf(fd,"%d  %-12s %s\n",i+1,notes[i].name,notes[i].title);
    }else if(strcmp(cmd,"PING")==0){
        usleep(120000);  // 延时120毫秒
        dprintf(fd,"PONG delay=120ms\n");
    }else if(strncmp(cmd,"GET ",4)==0){
        send_note(fd,cmd+4);
    }else{
        dprintf(fd,"ERR command\n");
    }
}

static void *worker(void *arg)
{
    int id=*(int*)arg;
    while(1){
        pthread_mutex_lock(&lock);
        while(count==0&&!stopping)
            pthread_cond_wait(&ready,&lock);
        if(count==0){
            pthread_mutex_unlock(&lock);
            return NULL;
        }
        int i=jobs[head];  // 取队首的任务
        head=(head+1)%MAX_CONN;
        count--;
        pthread_mutex_unlock(&lock);
        handle_request(&pool[i],id);
        pthread_mutex_lock(&lock);
        pool[i].used=0;
        int err=add_event(pool[i].fd,i);  // 重新监听
        pthread_mutex_unlock(&lock);
        if(err<0)
            close_conn(i);
    }
}

static void fail(const char *s)
{
    perror(s);
    _exit(2);
}

static void read_command(int i)
{
    pthread_mutex_lock(&lock);
    struct client *c=&pool[i];
    int fd=c->fd;
    pthread_mutex_unlock(&lock);
    int left=CMD_LEN-c->used-1;
    ssize_t r=recv(fd,c->text+c->used,left,MSG_DONTWAIT);
    if(r<0&&(errno==EAGAIN||errno==EINTR))
        return;
    if(r>0)
        c->used+=r;
    char *end=memchr(c->text,'\n',c->used);
    if(end==NULL&&r>0&&c->used<CMD_LEN-1){
        if(!start[i])
            start[i]=time(NULL);
        return;
    }
    epoll_ctl(ep,EPOLL_CTL_DEL,c->fd,NULL);
    start[i]=0;
    if(end!=NULL&&memchr(c->text,0,end-c->text)==NULL){
        *end=0;
        enqueue(i);
    }else
        close_conn(i);
}

static void new_client(int listenfd)
{
    int fd=accept(listenfd,NULL,NULL);
    if(fd<0)
        return;
    int j=add_conn(fd);
    if(j==MAX_CONN){
        close(fd);
        return;
    }
    struct timeval tv={3,0};
    setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&tv,sizeof(tv));
    int one=1;
    setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&one,sizeof(one));
    if(add_event(fd,j)<0)
        close_conn(j);
}

void server(int listenfd,int stopfd)
{
    pthread_t threads[THREAD_NUM];
    int ids[THREAD_NUM];
    for(int i=0;i<MAX_CONN;i++)
        pool[i].fd=-1;
    for(int i=0;i<THREAD_NUM;i++){
        ids[i]=i+1;
        int err=pthread_create(&threads[i],NULL,worker,&ids[i]);
        if(err!=0){
            errno=err;
            fail("pthread_create");
        }
    }
    ep=epoll_create1(0);
    if(ep<0)
        fail("epoll_create1");
    if(add_event(listenfd,LISTEN_EVENT)<0)
        fail("epoll_ctl");
    if(add_event(stopfd,EXIT_EVENT)<0)
        fail("epoll_ctl");

    struct epoll_event batch[MAX_CONN+2];
    int running=1;
    while(running){
        int n=epoll_wait(ep,batch,MAX_CONN+2,500);
        if(n<0&&errno!=EINTR)
            fail("epoll_wait");
        for(int b=0;b<n;b++){
            int i=batch[b].data.fd;
            if(i==EXIT_EVENT){
                running=0;
                break;
            }
            if(i==LISTEN_EVENT){
                new_client(listenfd);
                continue;
            }
            read_command(i);
        }
        for(int i=0;i<MAX_CONN;i++){
            if(start[i]&&time(NULL)-start[i]>=5){
                start[i]=0;
                close_conn(i);
            }
        }
    }

    close(listenfd);
    pthread_mutex_lock(&lock);
    stopping=1;
    pthread_cond_broadcast(&ready);
    pthread_mutex_unlock(&lock);
    for(int i=0;i<THREAD_NUM;i++)
        pthread_join(threads[i],NULL);
    close(ep);
    for(int i=0;i<MAX_CONN;i++)
        if(pool[i].fd!=-1)
            close(pool[i].fd);
}
