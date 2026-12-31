#define _GNU_SOURCE
#include <arpa/inet.h>
#include <sys/wait.h>
#include <sys/time.h>
#include <signal.h>
#include <pthread.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include "leaf.h"

#define N 4

static struct sockaddr_in addr;
static volatile sig_atomic_t quit;

static void stop(int sig)
{
    (void)sig;
    quit=1;
}

static void check(int r,const char *what)
{
    if(r<0){
        perror(what);
        exit(1);
    }
}

static FILE *conn[N];
static int busy[N];
static pthread_mutex_t lock=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t idle=PTHREAD_COND_INITIALIZER;

static int get_conn(void)
{
    pthread_mutex_lock(&lock);
    while(1){
        for(int i=0;i<N;i++){
            if(busy[i]==0){
                busy[i]=1;  // 这条连接正在用
                pthread_mutex_unlock(&lock);
                return i;
            }
        }
        pthread_cond_wait(&idle,&lock);
    }
}

static void put_conn(int i,int bad)
{
    if(bad&&conn[i]!=NULL){
        fclose(conn[i]);
        conn[i]=NULL;
    }
    pthread_mutex_lock(&lock);
    busy[i]=0;
    pthread_cond_signal(&idle);
    pthread_mutex_unlock(&lock);
}

static FILE *request(int i,const char *cmd)
{
    if(conn[i]==NULL){
        int fd=socket(AF_INET,SOCK_STREAM,0);
        if(fd<0)
            return NULL;
        struct timeval tv={6,0};
        setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&tv,sizeof(tv));
        if(connect(fd,(struct sockaddr*)&addr,sizeof(addr))<0){
            perror("connect");
            close(fd);
            return NULL;
        }
        conn[i]=fdopen(fd,"r");
        if(conn[i]==NULL){
            close(fd);
            return NULL;
        }
    }
    if(dprintf(fileno(conn[i]),"%s\n",cmd)<0)
        return NULL;
    return conn[i];
}

static int reply(const char *cmd,const char *expected)
{
    char line[256];
    int i=get_conn();
    FILE *in=request(i,cmd);
    int n=1;
    if(strcmp(cmd,"LIST")==0)
        n=NOTE_NUM;
    int found=0;
    if(in==NULL||fgets(line,sizeof(line),in)==NULL){
        put_conn(i,1);
        return 1;
    }
    printf("连接%d  %s",i+1,line);
    for(int j=0;j<n;j++){
        if(fgets(line,sizeof(line),in)==NULL){
            put_conn(i,1);
            return 1;
        }
        printf("  %s",line);
        if(strstr(line,expected)!=NULL)
            found=1;
    }
    put_conn(i,0);
    if(found==0)
        return 1;
    return 0;
}

static int save_file(FILE *in,const char *name)
{
    char buf[256],out[96],tmp[]="leaf-XXXXXX";
    long long size,total=0;

    if(fgets(buf,sizeof(buf),in)==NULL)
        return 1;
    printf("  %s",buf);
    if(fgets(buf,sizeof(buf),in)==NULL)
        return 1;
    if(sscanf(buf,"DATA %lld",&size)!=1||size<0)
        return 1;

    int fd=mkstemp(tmp);
    if(fd<0){
        perror("mkstemp");
        return 1;
    }
    FILE *fp=fdopen(fd,"wb");
    if(fp==NULL){
        close(fd);
        unlink(tmp);
        return 1;
    }

    while(total<size){
        int len=sizeof(buf);
        if(size-total<len)
            len=size-total;
        size_t n=fread(buf,1,len,in);
        if(n==0||fwrite(buf,1,n,fp)!=n)
            break;
        total+=n;
    }
    if(fclose(fp)!=0||total!=size){
        unlink(tmp);
        return 1;
    }

    snprintf(out,sizeof(out),"copy-%s",name);
    int i=1;
    while(link(tmp,out)<0){
        if(errno!=EEXIST){
            perror("link");
            unlink(tmp);
            return 1;
        }
        snprintf(out,sizeof(out),"copy-%d-%s",i,name);  // 重名就加个编号
        i++;
    }
    unlink(tmp);
    printf("  已保存 %s  %lld / %lld bytes\n",out,total,size);
    fp=fopen(out,"r");
    if(fp==NULL)
        return 1;
    while(fgets(buf,sizeof(buf),fp)!=NULL)
        printf("  %s",buf);
    fclose(fp);
    return 0;
}

static int download(const char *name)
{
    char cmd[80];
    snprintf(cmd,sizeof(cmd),"GET %s",name);
    int i=get_conn();
    FILE *in=request(i,cmd);
    int err=1;
    if(in!=NULL)
        err=save_file(in,name);
    put_conn(i,err);
    return err;
}

static void *ping(void *arg)
{
    int *ok=arg;
    if(reply("PING","PONG")==0)
        *ok=1;
    return NULL;
}

static int test_ping(void)
{
    pthread_t tid[8];
    int result[8]={0};
    int i,ok=0;
    for(i=0;i<8;i++){
        int err=pthread_create(&tid[i],NULL,ping,&result[i]);
        if(err!=0){
            fprintf(stderr,"%s\n",strerror(err));
            break;
        }
    }
    for(int j=0;j<i;j++){
        pthread_join(tid[j],NULL);
        ok+=result[j];
    }
    printf("  PONG %d/8\n",ok);
    if(ok==8)
        return 0;
    return 1;
}

static int demo(void)
{
    puts("[1] LIST");
    int err=reply("LIST","thread.txt");
    puts("[2] GET thread.txt");
    err+=download("thread.txt");
    puts("[3] PING x 8");
    err+=test_ping();
    puts("[4] GET ../main.c");
    err+=reply("GET ../main.c","ERR denied");
    puts("[5] PING");
    err+=reply("PING","PONG");
    printf("  failed=%d\n",err);
    return err!=0;
}

static void menu(void)
{
    char s[64];
    while(!quit){
        puts("\n校园资料站");
        puts("l 查看目录    1 下载文件读写笔记    2 下载进程笔记    3 下载线程笔记");
        puts("p 心跳测试    b 并发测试    t 测试非法文件名    q 退出");
        printf("选择 > ");
        if(fgets(s,sizeof(s),stdin)==NULL||s[0]=='q')
            break;
        int err=0;
        if(s[0]>='1'&&s[0]<'1'+NOTE_NUM){
            int index=s[0]-'1';
            if(download(notes[index].name)!=0)
                puts("下载失败");
            continue;
        }
        switch(s[0]){
        case 'l':
            err=reply("LIST","io.txt");
            break;
        case 'b':
            err=test_ping();
            break;
        case 'p':
            err=reply("PING","PONG");
            break;
        case 't':
            err=reply("GET ../main.c","ERR denied");
            break;
        default:
            puts("请输入菜单中的单个字符。");
        }
        if(err)
            puts("请求失败，请检查 share 目录及当前目录权限。");
    }
}

int main(int argc,char *argv[])
{
    int port[2],p[2];
    setbuf(stdout,NULL);
    signal(SIGPIPE,SIG_IGN);
    signal(SIGINT,SIG_IGN);
    check(pipe(p),"pipe");
    check(pipe(port),"pipe");
    addr.sin_family=AF_INET;
    addr.sin_addr.s_addr=htonl(INADDR_LOOPBACK);

    pid_t pid=fork();
    if(pid<0){
        perror("fork");
        return 1;
    }
    if(pid==0){
        close(p[1]);
        close(port[0]);
        int sock=socket(AF_INET,SOCK_STREAM|SOCK_NONBLOCK,0);
        check(sock,"socket");
        check(bind(sock,(struct sockaddr*)&addr,sizeof(addr)),"bind");
        check(listen(sock,32),"listen");
        socklen_t len=sizeof(addr);
        check(getsockname(sock,(struct sockaddr*)&addr,&len),"getsockname");
        check(write(port[1],&addr.sin_port,sizeof(addr.sin_port)),"write");  // 把端口号传给父进程
        close(port[1]);
        server(sock,p[0]);
        _exit(0);
    }
    close(p[0]);
    close(port[1]);
    if(read(port[0],&addr.sin_port,sizeof(addr.sin_port))!=sizeof(addr.sin_port)){
        waitpid(pid,NULL,0);
        return 1;
    }
    close(port[0]);
    struct sigaction sa={0};
    sigemptyset(&sa.sa_mask);
    sa.sa_handler=stop;
    sigaction(SIGINT,&sa,NULL);
    printf("客户端 pid=%d  服务端 pid=%d  127.0.0.1:%d\n",
           (int)getpid(),(int)pid,ntohs(addr.sin_port));
    printf("客户端连接池 %d 个，服务端工作线程 %d 个\n",N,THREAD_NUM);

    int err=0;
    if(argc==2&&strcmp(argv[1],"--demo")==0)
        err=demo();
    else
        menu();
    for(int i=0;i<N;i++)
        if(conn[i])
            fclose(conn[i]);
    close(p[1]);  // 通知子进程退出

    int status;
    pid_t r;
    do{
        r=waitpid(pid,&status,0);
    }while(r<0&&errno==EINTR);
    if(r<0){
        perror("waitpid");
        return 1;
    }
    if(!WIFEXITED(status)||WEXITSTATUS(status)!=0)
        return 1;
    printf("waitpid %d OK\n",(int)pid);
    return err;
}
