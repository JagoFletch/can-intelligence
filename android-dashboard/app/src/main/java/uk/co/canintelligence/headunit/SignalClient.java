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
