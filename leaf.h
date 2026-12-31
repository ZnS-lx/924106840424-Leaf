#ifndef LEAF_H
#define LEAF_H

#define MAX_CONN 32
#define THREAD_NUM 3

struct note
{
    const char *name;
    const char *title;
};

#define NOTE_NUM 3
static const struct note notes[NOTE_NUM]={
    {"io.txt","文件读写与短写"},
    {"fork.txt","父子进程与回收"},
    {"thread.txt","互斥锁与条件变量"}
};

void server(int listenfd,int stopfd);

#endif
