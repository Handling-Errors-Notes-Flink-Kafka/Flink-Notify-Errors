package com.notify.model;


import java.util.List;

public class JobDetail {
    public String jid;
    public String name;
    public boolean isStoppable;
    public String state;
    public long start_time;
    public long end_time;
    public long duration;
    public long maxParallelism;
    public long now;
    public Object timestamps;
    public List<Object> vertices;
    public Object status_counts;
    public Object plan;

}
