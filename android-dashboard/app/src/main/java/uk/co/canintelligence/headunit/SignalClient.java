package uk.co.canintelligence.headunit;
import java.net.*;
import java.io.*;
import org.json.*;

final class SignalClient {
 private SignalClient(){}
 static JSONObject read(String base,String path,int timeout)throws Exception{
  HttpURLConnection c=(HttpURLConnection)new URL(base+path).openConnection();c.setConnectTimeout(timeout);c.setReadTimeout(timeout);c.setInstanceFollowRedirects(false);c.setRequestMethod("GET");c.setUseCaches(false);
  try{if(c.getResponseCode()!=200)throw new IOException("HTTP "+c.getResponseCode());try(InputStream in=c.getInputStream();ByteArrayOutputStream out=new ByteArrayOutputStream()){byte[] b=new byte[4096];int n;while((n=in.read(b))!=-1){out.write(b,0,n);if(out.size()>262144)throw new IOException("Response too large");}return new JSONObject(out.toString("UTF-8"));}}finally{c.disconnect();}
 }
 static JSONObject placeRequest(String base,String method,JSONObject body)throws Exception{
  return request(base,"/api/interesting-places",method,body);
 }
 static JSONObject request(String base,String path,String method,JSONObject body)throws Exception{
  HttpURLConnection conn=(HttpURLConnection)new URL(base+path).openConnection();
  conn.setConnectTimeout(3000);conn.setReadTimeout(5000);conn.setInstanceFollowRedirects(false);conn.setRequestMethod(method);conn.setUseCaches(false);conn.setRequestProperty("X-CAN-Intelligence-Client","headunit");
  try{
   if(!"GET".equals(method)){conn.setDoOutput(true);conn.setRequestProperty("Content-Type","application/json");try(OutputStream out=conn.getOutputStream()){out.write((body==null?"{}":body.toString()).getBytes("UTF-8"));}}
   int code=conn.getResponseCode();try(InputStream in=code>=200&&code<300?conn.getInputStream():conn.getErrorStream();ByteArrayOutputStream out=new ByteArrayOutputStream()){if(in==null)throw new IOException("HTTP "+code);byte[] b=new byte[4096];int n;while((n=in.read(b))!=-1){out.write(b,0,n);if(out.size()>1048576)throw new IOException("Response too large");}String raw=out.toString("UTF-8");if(code<200||code>=300){try{throw new IOException(new JSONObject(raw).optString("error","HTTP "+code));}catch(JSONException invalid){throw new IOException("HTTP "+code+(code==404?" — Pi update required":""));}}return new JSONObject(raw);}
  }finally{conn.disconnect();}
 }
 static JSONObject readSignals(String base,int timeout)throws Exception{
  JSONObject data=read(base,"/api/signals/live",timeout);JSONArray items=data.getJSONArray("signals");
  for(int i=0;i<items.length();i++){
   JSONObject s=items.optJSONObject(i);if(s==null)continue;
   double v=s.optDouble("value",Double.NaN);boolean live="live".equals(s.optString("state"))&&Double.isFinite(v);
   s.put("available",live);s.put("status",s.optString("state","unavailable"));if(!live)s.put("value",JSONObject.NULL);
   if("current_gear".equals(s.optString("id"))&&live)s.put("label",v==-1?"R":(v>=1&&v<=6&&v==Math.floor(v)?Integer.toString((int)v):"Unknown"));
  }
  return data;
 }
}
