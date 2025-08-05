package com.notify.helper;

import com.notify.model.*;
import org.apache.commons.io.IOUtils;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Scanner;

public class NotifyJobProcessHelper {

    public static LJob jsonGetRequest(String urlQueryString, ObjectMapper mapper, Notify notify, boolean isFirstTime) throws IOException {
        String json = null;
        LJob rs=null;
        try {
            URL url = new URL(urlQueryString);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setDoOutput(true);
            connection.setInstanceFollowRedirects(false);
            connection.setRequestMethod("GET");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("charset", "utf-8");
            connection.connect();
            InputStream inStream = connection.getInputStream();
            json = new Scanner(inStream, "UTF-8").next();
            rs =mapper.readValue(json,LJob.class);
        } catch (IOException ex) {
            notify.callEvent(urlQueryString+ ":" + ex.getMessage(), isFirstTime);
        }
        return rs;
    }

    public static LHistory jsonGetRequestHistory(String urlQueryString, ObjectMapper mapper, Notify notify, boolean isFirstTime) throws IOException {
        String json = null;
        LHistory rs=null;
        try {
            URL url = new URL(urlQueryString);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setDoOutput(true);
            connection.setInstanceFollowRedirects(false);
            connection.setRequestMethod("GET");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("charset", "utf-8");
            connection.connect();
            InputStream inStream = connection.getInputStream();
            json = new Scanner(inStream, StandardCharsets.UTF_8).useDelimiter("\\A").next();
            rs =mapper.readValue(json,LHistory.class);
        } catch (IOException ex) {
            if (!ex.getMessage().contains("Server returned HTTP response code: 500 for URL")){
                notify.callEvent(urlQueryString+ ":" + ex.getMessage(),isFirstTime);
            }
        }
        return rs;
    }

    public static class Notify {

        NotificationSender notificationSender = new ConsoleNotificationSender();


        public boolean callEvent(String message, boolean isFirstTime) throws IOException {
            if (isFirstTime)
            {
                return true;
            }
            boolean result = false;
            try {
                notificationSender.send(message);
                result = true;
            } catch (Exception e) {
                e.printStackTrace();
                result = false;
            }
            return result;
        }
    }


    public static JobDetail jsonGetRequestDetail(String urlQueryString, ObjectMapper mapper, Notify notify, boolean isFirstTime) throws IOException {
        String json = null;
        JobDetail kq = new JobDetail();
        try {
            URL url = new URL(urlQueryString);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setDoOutput(true);
            connection.setInstanceFollowRedirects(false);
            connection.setRequestMethod("GET");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("charset", "utf-8");
            connection.connect();
            InputStream inStream = connection.getInputStream();
            json = IOUtils.toString(inStream, StandardCharsets.UTF_8);
            json = json.replace("start-time","start_time");
            json = json.replace("end-time","end_time");
            json=json.replace("status-counts","status_counts");
            kq=mapper.readValue(json,JobDetail.class);
        } catch (IOException ex) {
            notify.callEvent(urlQueryString + ":" + ex.getMessage(),isFirstTime);
        }
        return kq;
    }

    public static JobException jsonGetRequestException(String urlQueryString, ObjectMapper mapper, Notify notify, boolean isFirstTime) throws IOException {
        String json = null;
        JobException kq = new JobException();
        try {
            URL url = new URL(urlQueryString);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setDoOutput(true);
            connection.setInstanceFollowRedirects(false);
            connection.setRequestMethod("GET");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("charset", "utf-8");
            connection.connect();
            InputStream inStream = connection.getInputStream();
            json = IOUtils.toString(inStream, StandardCharsets.UTF_8);
            json = json.replace("root-exception","root_exception");
            json = json.replace("all-exceptions","all_exceptions");
            kq=mapper.readValue(json,JobException.class);
        } catch (IOException ex) {
            notify.callEvent(urlQueryString+":"+ex.getMessage(), isFirstTime);
        }
        return kq;
    }

    public static  void subProcessElements(String[]arrURL, ObjectMapper mapper, ValueState<LJob> lJobValueState, ValueState<LJobDetail> lJobDetailValueState, ValueState<LJobException> lJobExceptionValueState, Notify notify, boolean isFirstTime) throws IOException {
        for (int index=0;index<arrURL.length;index++) {

            LJob lstJobNew = jsonGetRequest(arrURL[index] + "/jobs", mapper, notify,isFirstTime);
            if (lstJobNew == null) {
                lstJobNew = new LJob();
                lstJobNew.jobs = new ArrayList<>();
            }
            LJob lstJobOld = lJobValueState.value();
            if (lstJobOld == null) {
                lstJobOld = new LJob();
                lstJobOld.jobs = new ArrayList<>();
            }
            LJobDetail lstJobOldDetail = lJobDetailValueState.value();
            if (lstJobOldDetail == null) {
                lstJobOldDetail = new LJobDetail();
                lstJobOldDetail.JobDetails = new ArrayList<>();
            }

            LJobException lstJobOldException = lJobExceptionValueState.value();
            if(lstJobOldException==null){
                lstJobOldException = new LJobException();
                lstJobOldException.JobExceptions = new ArrayList<>();
            }
            Map<String, String> mapJobNew = new HashMap<>();
            Map<String, String> mapJobOld = new HashMap<>();
            for (Job h : lstJobNew.jobs) {
                mapJobNew.put(h.id, h.status);
            }
            for (Job k : lstJobOld.jobs) {
                mapJobOld.put(k.id, k.status);
            }


            Map<String, Long> mapExceptionOld = new HashMap<>();
            for (JobException k : lstJobOldException.JobExceptions) {
                String strException=String.valueOf(k.root_exception);
                int iOfSpace=strException.indexOf(" ");
                String id = strException.substring(0,iOfSpace);
                mapExceptionOld.put(id, k.timestamp);
            }

            for (Map.Entry<String, String> e : mapJobNew.entrySet()) {
                LHistory history = jsonGetRequestHistory(arrURL[index] + "/jobs" + "/" + e.getKey()+"/checkpoints",mapper, notify,isFirstTime);
                if (history!=null&&history.history.size()>3){
                    History[] array = history.history.toArray(new History[history.history.size()]);
                    String complete = "COMPLETED";
                    boolean isPass=false;
                    if(array[0].status.equals(complete)||array[1].status.equals(complete)||array[2].status.equals(complete)){
                        isPass=true;
                    }else {
                        if(history.history.size()>7){
                            boolean isStopNotifyCheckpoint=true;
                            for (int i =3;i<7;i++){
                                if (array[i].status.equals(complete)){
                                    isStopNotifyCheckpoint = false;
                                    break;
                                }
                            }
                            isPass = isStopNotifyCheckpoint;
                        }
                    }
                    LJob lstJobCheckPoint = jsonGetRequest(arrURL[index] + "/jobs", mapper, notify,isFirstTime);
                    for (Job h : lstJobCheckPoint.jobs) {
                        if(h.id.equals(e.getKey())){
                            if (h.status.equals("CANCELED")||h.status.equals("FAILED")||h.status.equals("FINISHED")){
                                isPass=true;
                            }
                            break;
                        }
                    }
                    if (!isPass){
                        JobDetail jobDetail = jsonGetRequestDetail(arrURL[index] + "/jobs" + "/" + e.getKey(),mapper, notify,isFirstTime);
                        notify.callEvent("Check point "+jobDetail.name +" false 3 time recently: "+arrURL[index] + "/jobs" + "/" + e.getKey()+"/checkpoints",isFirstTime);
                    }
                }
                if (!mapJobOld.containsKey(e.getKey())) {
                    mapJobOld.put(e.getKey(), e.getValue());
                    JobDetail jobDetail = jsonGetRequestDetail(arrURL[index] + "/jobs" + "/" + e.getKey(),mapper, notify,isFirstTime);
                    lstJobOldDetail.JobDetails.add(jobDetail);
                    notify.callEvent(arrURL[index] + " Job: " + jobDetail.name + " code:" + e.getKey() + " " + mapJobOld.get(e.getKey()),isFirstTime);

                    JobException jobException = jsonGetRequestException(arrURL[index] + "/jobs" + "/" + e.getKey()+"/exceptions", mapper, notify,isFirstTime);
                    jobException.root_exception=e.getKey()+" "+jobException.root_exception;
                    lstJobOldException.JobExceptions.add(jobException);
                    String strException=String.valueOf(jobException.root_exception);
                    int iOfSpace=strException.indexOf(" ");
                    String id = strException.substring(0,iOfSpace);
                    mapExceptionOld.put(id,jobException.timestamp);
                    if(!jobException.root_exception.equals(e.getKey()+" "+"null")){
                        notify.callEvent("Exception:"+jobException.root_exception,isFirstTime);
                        int causeByIndex = (jobException.root_exception.indexOf("Caused by:"));
                        if(causeByIndex>0){
                            String causeBy = jobException.root_exception.substring(causeByIndex,jobException.root_exception.length());
                            notify.callEvent(causeBy,isFirstTime);
                        }

                    }


                }
            }


            for (Map.Entry<String, String> e : mapJobOld.entrySet()) {
                if (mapJobNew.containsKey(e.getKey())) {
                    if (!mapJobNew.get(e.getKey()).equals(e.getValue())) {
                        String status = mapJobNew.get(e.getKey());
                        mapJobOld.put(e.getKey(), status);
                        JobDetail jobDetail = jsonGetRequestDetail(arrURL[index] + "/jobs" + "/" + e.getKey(), mapper, notify,isFirstTime);
                        notify.callEvent(arrURL[index] + " Job: " + jobDetail.name + " code:" + e.getKey() + " " + mapJobOld.get(e.getKey()),isFirstTime);

                        JobException jobException = jsonGetRequestException(arrURL[index] + "/jobs" + "/" + e.getKey()+"/exceptions", mapper, notify,isFirstTime);
                        jobException.root_exception=e.getKey()+" "+jobException.root_exception;
                        lstJobOldException.JobExceptions.add(jobException);
                        String strException=String.valueOf(jobException.root_exception);
                        int iOfSpace=strException.indexOf(" ");
                        String id = strException.substring(0,iOfSpace);
                        if(mapExceptionOld.get(id)<jobException.timestamp){
                            mapExceptionOld.put(id,jobException.timestamp);
                            if(!jobException.root_exception.equals(e.getKey()+" "+"null")){
                                notify.callEvent("Exception:"+jobException.root_exception,isFirstTime);
                                int causeByIndex = (jobException.root_exception.indexOf("Caused by:"));
                                if(causeByIndex>0){
                                    String causeBy = jobException.root_exception.substring(causeByIndex,jobException.root_exception.length());
                                    notify.callEvent(causeBy,isFirstTime);
                                }
                            }

                        }

                    }
                }
            }

            lJobDetailValueState.update(lstJobOldDetail);
            lJobExceptionValueState.update(lstJobOldException);
            LJob temp = new LJob();
            temp.jobs = new ArrayList<>();
            for (Map.Entry<String, String> e : mapJobOld.entrySet()) {
                Job addJob = new Job();
                addJob.id = e.getKey();
                addJob.status = e.getValue();
                temp.jobs.add(addJob);
            }
            lJobValueState.update(temp);
        }
    }
}
