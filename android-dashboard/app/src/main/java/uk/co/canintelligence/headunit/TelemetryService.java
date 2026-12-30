package uk.co.canintelligence.headunit;
import android.app.*;
import android.content.*;
import android.os.*;
import android.provider.Settings;
import android.view.*;
import android.webkit.WebView;
import org.json.*;
import java.net.*;
import java.io.*;
import java.util.concurrent.*;

public class TelemetryService extends Service {
 private final Handler ui=new Handler(Looper.getMainLooper());
 private final ExecutorService pool=Executors.newSingleThreadExecutor();
 private volatile String base="";
 private volatile int generation=0;
 private boolean running,busy,overlayEnabled,loaded;
 private long lastGood;
 private volatile long nextTelemetry,nextCurves;
 private JSONArray curves=new JSONArray();
 private WebView overlay;
 private WindowManager wm;
 private JSONObject latestTelemetry;
 private final Runnable tick=new Runnable(){public void run(){if(!running)return;if(SystemClock.elapsedRealtime()-lastGood>1000)hide();if(!busy&&!base.isEmpty())poll();ui.postDelayed(this,250);}};
 @Override public IBinder onBind(Intent i){return null;}
 @Override public int onStartCommand(Intent intent,int flags,int id){
  if(intent==null||intent.getStringExtra("base")==null){stopSelf();return START_NOT_STICKY;}
  base=intent.getStringExtra("base");generation++;overlayEnabled=intent.getBooleanExtra("overlay",false);lastGood=0;nextTelemetry=0;nextCurves=0;curves=new JSONArray();hide();
  NotificationManager nm=getSystemService(NotificationManager.class);
  nm.createNotificationChannel(new NotificationChannel("telemetry","CAN telemetry",NotificationManager.IMPORTANCE_LOW));
  PendingIntent open=PendingIntent.getActivity(this,0,new Intent(this,MainActivity.class),PendingIntent.FLAG_IMMUTABLE);
  Notification n=new Notification.Builder(this,"telemetry").setSmallIcon(android.R.drawable.ic_menu_info_details).setContentTitle("CAN Intelligence").setContentText("Local telemetry connected in background when available").setContentIntent(open).setOngoing(true).build();
  startForeground(8090,n);
  if(!running){running=true;ui.post(tick);}return START_NOT_STICKY;
 }
 private JSONObject get(String path)throws Exception{
  HttpURLConnection c=(HttpURLConnection)new URL(base+path).openConnection();c.setConnectTimeout(400);c.setReadTimeout(400);c.setInstanceFollowRedirects(false);
  try{if(c.getResponseCode()!=200)throw new IOException();try(InputStream in=c.getInputStream();ByteArrayOutputStream out=new ByteArrayOutputStream()){byte[] b=new byte[4096];int n;while((n=in.read(b))!=-1){out.write(b,0,n);if(out.size()>262144)throw new IOException();}return new JSONObject(out.toString("UTF-8"));}}finally{c.disconnect();}
 }
 private void poll(){busy=true;int token=generation;pool.execute(()->{
  try{JSONObject p=get("/api/parking");long now=SystemClock.elapsedRealtime();ui.post(()->{if(!running||token!=generation)return;lastGood=now;JSONObject r=p.optJSONObject("reading");if(overlayEnabled&&Settings.canDrawOverlays(this)&&p.optBoolean("ready")&&r!=null&&r.optBoolean("active"))show(p);else hide();});
   if(now>=nextTelemetry){nextTelemetry=now+1000;try{JSONObject t=get("/api/telemetry");ui.post(()->{if(running&&token==generation)latestTelemetry=t;});}catch(Exception ignored){}}
   if(now>=nextCurves){nextCurves=now+30000;JSONArray c=new JSONArray();for(int i=0;i<4;i++){try{JSONArray k=get("/api/parking/calibration?sensor="+i).optJSONArray("knots");c.put(k==null?JSONObject.NULL:k);}catch(Exception e){c.put(JSONObject.NULL);}}ui.post(()->{if(running&&token==generation)curves=c;});}
  }catch(Exception e){ui.post(()->{if(token==generation){lastGood=0;hide();}});}finally{ui.post(()->busy=false);}
 });}
 @android.annotation.SuppressLint("SetJavaScriptEnabled")
 private void show(JSONObject p){
  if(overlay==null){try{wm=getSystemService(WindowManager.class);overlay=new WebView(this);overlay.getSettings().setJavaScriptEnabled(true);overlay.getSettings().setAllowFileAccess(false);overlay.getSettings().setAllowContentAccess(false);overlay.setWebViewClient(new android.webkit.WebViewClient(){@Override public boolean shouldOverrideUrlLoading(WebView v,android.webkit.WebResourceRequest r){return true;}@Override public void onPageFinished(WebView v,String u){loaded=true;v.evaluateJavascript("show('parking');document.querySelector('nav').style.display='none';",null);}});overlay.loadUrl("file:///android_asset/parking.html");int width=(int)(getResources().getDisplayMetrics().widthPixels*0.42),height=(int)(getResources().getDisplayMetrics().heightPixels*0.8);WindowManager.LayoutParams params=new WindowManager.LayoutParams(width,height,WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE,android.graphics.PixelFormat.TRANSLUCENT);params.gravity=Gravity.TOP|Gravity.END;wm.addView(overlay,params);}catch(Exception e){hide();return;}}
  if(loaded)overlay.evaluateJavascript("render(JSON.parse("+JSONObject.quote(p.toString())+"),JSON.parse("+JSONObject.quote(curves.toString())+"))",null);
 }
 private void hide(){if(overlay!=null){try{if(wm!=null)wm.removeView(overlay);}catch(Exception ignored){}overlay.destroy();overlay=null;loaded=false;}}
 @Override public void onDestroy(){running=false;generation++;ui.removeCallbacks(tick);hide();pool.shutdownNow();super.onDestroy();}
}
