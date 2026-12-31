package uk.co.canintelligence.headunit;
import android.content.Context;
import android.net.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import org.json.*;

final class NetworkScanner {
 static List<String> scan(Context context)throws Exception {
  ConnectivityManager cm=context.getSystemService(ConnectivityManager.class);
  LinkedHashMap<String,Network> targets=new LinkedHashMap<>();
  for(Network network:cm.getAllNetworks()){
   NetworkCapabilities caps=cm.getNetworkCapabilities(network);
   LinkProperties lp=cm.getLinkProperties(network);
   if(caps==null||lp==null||!(caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)||caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)))continue;
   for(LinkAddress link:lp.getLinkAddresses()){
    if(!(link.getAddress() instanceof Inet4Address)||link.getAddress().isLoopbackAddress()||link.getAddress().isLinkLocalAddress())continue;
    byte[] a=link.getAddress().getAddress();long ip=0;for(byte b:a)ip=(ip<<8)|(b&255);
    int prefix=Math.max(24,link.getPrefixLength());if(prefix>=31)continue;
    long mask=(0xffffffffL<<(32-prefix))&0xffffffffL,start=ip&mask,end=start|(~mask&0xffffffffL);
    for(long n=start+1;n<end;n++){if(n==ip)continue;String host=(n>>24&255)+"."+(n>>16&255)+"."+(n>>8&255)+"."+(n&255);if(targets.size()<508)targets.putIfAbsent(host,network);}
   }
  }
  if(targets.isEmpty())throw new IllegalStateException("Connect to Wi-Fi first");
  ExecutorService pool=Executors.newFixedThreadPool(12);
  List<String> found=Collections.synchronizedList(new ArrayList<>());
  try{
   List<Callable<Void>> tasks=new ArrayList<>();
   for(Map.Entry<String,Network> e:targets.entrySet())tasks.add(()->{try{
    String base="http://"+e.getKey()+":8090";
    JSONObject health=read(e.getValue(),base+"/api/health",550);
    if(!"ok".equals(health.optString("status")))return null;
    JSONObject signals=read(e.getValue(),base+"/api/signals/live",1200);
    JSONArray list=signals.optJSONArray("signals");if(list==null)return null;
    JSONObject parking=read(e.getValue(),base+"/api/parking",1200);
    if(parking.has("ready")&&parking.get("ready") instanceof Boolean)found.add(e.getKey());
   }catch(Exception ignored){}return null;});
   pool.invokeAll(tasks,45,TimeUnit.SECONDS);
  }finally{pool.shutdownNow();}
  ArrayList<String> result=new ArrayList<>(found);Collections.sort(result);return result;
 }
 private static JSONObject read(Network network,String url,int timeout)throws Exception{
  HttpURLConnection c=(HttpURLConnection)network.openConnection(new URL(url),java.net.Proxy.NO_PROXY);c.setConnectTimeout(timeout);c.setReadTimeout(timeout);c.setInstanceFollowRedirects(false);c.setUseCaches(false);
  try{if(c.getResponseCode()!=200)throw new java.io.IOException("HTTP error");try(java.io.InputStream in=c.getInputStream();java.io.ByteArrayOutputStream out=new java.io.ByteArrayOutputStream()){byte[] b=new byte[4096];int n;while((n=in.read(b))!=-1){if(out.size()+n>262144)throw new java.io.IOException("Response too large");out.write(b,0,n);}return new JSONObject(out.toString("UTF-8"));}}finally{c.disconnect();}
 }
}
