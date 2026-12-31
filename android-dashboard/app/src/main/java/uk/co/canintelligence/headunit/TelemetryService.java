package uk.co.canintelligence.headunit;

import android.app.*;
import android.content.*;
import android.content.res.Configuration;
import android.graphics.Color;
import android.graphics.PixelFormat;
import android.os.*;
import android.provider.Settings;
import android.util.DisplayMetrics;
import android.view.*;
import android.webkit.*;
import org.json.*;
import java.util.concurrent.*;

public class TelemetryService extends Service {
 static volatile boolean settingsVisible=false;
 private final Handler ui=new Handler(Looper.getMainLooper());
 private final ExecutorService signalWorker=Executors.newSingleThreadExecutor(),parkingWorker=Executors.newSingleThreadExecutor(),calibrationWorker=Executors.newSingleThreadExecutor();
 private SharedPreferences prefs;
 private final ExecutorService placesWorker=Executors.newSingleThreadExecutor();private boolean placeBusy;
 private boolean placeInput;
 private void placeRequest(String action,String token,String note){
  if(placeBusy)return;if(base.isEmpty()){js("placeReply("+JSONObject.quote(action)+",false,'','Pi not connected')");return;}
  if(!"capture".equals(action)&&!"save".equals(action)&&!"dismiss".equals(action))return;
  if(token.length()>128||note.length()>8000)return;
  placeBusy=true;final String target=base;final int epoch=generation;final WebView origin=bar;
  placesWorker.execute(()->{String resultToken="",error="";boolean ok=false;
   try{JSONObject body=new JSONObject().put("action",action).put("token",token).put("note",note);JSONObject result=SignalClient.request(target,"/api/interesting-places/draft","POST",body);resultToken=result.optString("token");ok=true;}catch(Exception e){error=e.getMessage()==null?"Pi request failed":e.getMessage();}
   final String t=resultToken,msg=error;final boolean success=ok;
   ui.post(()->{placeBusy=false;if(running&&epoch==generation&&origin==bar)js("placeReply("+JSONObject.quote(action)+","+success+","+JSONObject.quote(t)+","+JSONObject.quote(msg)+")");});
  });
 }
 private final ExecutorService recoveryWorker=Executors.newSingleThreadExecutor();
 private static final long RETRY_LIMIT=300000L;
 private long retryStarted,nextRecovery,lastApiSuccess,lastTick;private boolean recoveryBusy,retryExpired;
 private void resetRecovery(long now){retryStarted=now;nextRecovery=now+5000;lastApiSuccess=0;retryExpired=false;}
 private void recover(long now){
  if(lastApiSuccess>0&&now-lastApiSuccess<3000)return;
  if(lastApiSuccess>0){retryStarted=lastApiSuccess;lastApiSuccess=0;}
  if(now-retryStarted>=RETRY_LIMIT){retryExpired=true;return;}
  if(recoveryBusy||now<nextRecovery)return;
  nextRecovery=now+30000;recoveryBusy=true;final int token=generation;
  recoveryWorker.execute(()->{try{
   java.util.List<String> found=NetworkScanner.scan(this);
   ui.post(()->{if(!running||token!=generation||retryExpired||SystemClock.elapsedRealtime()-retryStarted>=RETRY_LIMIT)return;
    if(found.size()==1&&(lastApiSuccess==0||SystemClock.elapsedRealtime()-lastApiSuccess>=3000)){
     String host=found.get(0),target="http://"+host+":8090";
     if(!target.equals(base))prefs.edit().putString("host",host).putString("base",target).apply();
    }
   });
  }catch(Exception ignored){}finally{ui.post(()->recoveryBusy=false);}});
 }

 private String base=""; private int generation; private boolean running,signalBusy,parkingBusy,calibrationBusy,loaded,expanded,autoParking;
 private long signalAt,parkingAt,nextSignal,nextParking,nextCalibration;
 private JSONObject signals=new JSONObject(),parking;private JSONArray curves=new JSONArray();
 private ForegroundApp foreground;private long nextForeground;private boolean carplay,bubbleOpen;private String visibility="always";private WebView bar;private WindowManager wm;private WindowManager.LayoutParams params;private int lastCompactDp=-1;private String cachedCatalogue="";
 private final Runnable tick=new Runnable(){public void run(){if(!running)return;long now=SystemClock.elapsedRealtime();if(lastTick>0&&now-lastTick>15000){resetRecovery(now);signalAt=parkingAt=nextSignal=nextParking=nextCalibration=nextForeground=0;}lastTick=now;String configured=prefs.getString("base","");if(!configured.isEmpty()&&!configured.equals(base)){base=configured;generation++;resetRecovery(now);signalAt=parkingAt=nextSignal=nextParking=nextCalibration=0;signals=new JSONObject();parking=null;curves=new JSONArray();pushSignals();pushParking();}if(now>=nextForeground){nextForeground=now+500;String pkg=foreground.read(),selected=prefs.getString("carplay_package","");carplay=!selected.isEmpty()&&selected.equals(pkg);}String mode=prefs.getString("visibility_mode","always");if(!mode.equals(visibility)){visibility=mode;bubbleOpen=false;expanded=false;js("resetBar()");}if(settingsVisible||!Settings.canDrawOverlays(TelemetryService.this)||("carplay".equals(visibility)&&!carplay)){removeBar();}else{if(bar==null)createBar();resizeBar();}
 if(signalAt>0&&now-signalAt>2000){signalAt=0;pushSignals();}
 if(parkingAt>0&&now-parkingAt>900){parkingAt=0;parking=null;pushParking();}
 recover(now);if(!base.isEmpty()&&!retryExpired){if(!signalBusy&&now>=nextSignal){nextSignal=now+400;pollSignals();}if(!parkingBusy&&now>=nextParking){nextParking=now+250;pollParking();}if(!calibrationBusy&&now>=nextCalibration){nextCalibration=now+30000;pollCalibration();}}
 ui.postDelayed(this,200);}};
 @Override public IBinder onBind(Intent intent){return null;}
 @Override public int onStartCommand(Intent intent,int flags,int id){
  prefs=getSharedPreferences("headunit",MODE_PRIVATE);
  if(intent==null&&!prefs.getBoolean("telemetry_requested",prefs.getBoolean("boot",true))){stopSelf();return START_NOT_STICKY;}
  if(intent!=null&&"ensure".equals(intent.getAction())&&running)return START_STICKY;
  String requested=intent==null?null:intent.getStringExtra("base");
  foreground=new ForegroundApp(this);base=requested==null||requested.isEmpty()?prefs.getString("base",""):requested;generation++;resetRecovery(SystemClock.elapsedRealtime());autoParking=intent!=null&&intent.hasExtra("overlay")?intent.getBooleanExtra("overlay",false):prefs.getBoolean("overlay",false);
  prefs.edit().putBoolean("telemetry_requested",true).putString("startup_status",intent==null?"Service restored by Android":"Telemetry service started").apply();signalAt=parkingAt=nextSignal=nextParking=nextCalibration=0;signals=new JSONObject();parking=null;curves=new JSONArray();expanded=false;
  NotificationManager nm=getSystemService(NotificationManager.class);nm.createNotificationChannel(new NotificationChannel("telemetry","CAN Intelligence",NotificationManager.IMPORTANCE_LOW));
  PendingIntent open=PendingIntent.getActivity(this,0,new Intent(this,MainActivity.class),PendingIntent.FLAG_IMMUTABLE);
  Notification n=new Notification.Builder(this,"telemetry").setSmallIcon(android.R.drawable.ic_menu_info_details).setContentTitle("CAN Intelligence").setContentText("Live telemetry bar · local Wi-Fi").setContentIntent(open).setOngoing(true).build();startForeground(8090,n);
  if(bar!=null){js("resetBar()");pushSignals();pushParking();}if(!running){running=true;ui.post(tick);}return START_STICKY;
 }
 private void pollSignals(){signalBusy=true;final int token=generation;final String target=base;signalWorker.execute(()->{try{JSONObject result=SignalClient.readSignals(target,500);ui.post(()->{if(running&&token==generation){signals=result;signalAt=SystemClock.elapsedRealtime();lastApiSuccess=signalAt;retryExpired=false;cacheCatalogue(result);pushSignals();}});}catch(Exception ignored){ui.post(()->{if(running&&token==generation){signalAt=0;pushSignals();}});}finally{ui.post(()->signalBusy=false);}});}
 private void cacheCatalogue(JSONObject result){try{JSONArray list=result.getJSONArray("signals"),metadata=new JSONArray();for(int i=0;i<list.length();i++){JSONObject source=list.optJSONObject(i);if(source==null)continue;JSONObject item=new JSONObject();for(String key:new String[]{"id","name","unit","precision","confidence"})if(source.has(key))item.put(key,source.get(key));item.put("state","unavailable");item.put("value",JSONObject.NULL);metadata.put(item);}String json=new JSONObject().put("signals",metadata).toString();if(!json.equals(cachedCatalogue)){cachedCatalogue=json;if(!json.equals(prefs.getString("bar_catalogue","")))prefs.edit().putString("bar_catalogue",json).apply();}}catch(JSONException ignored){}}
 private void pollParking(){parkingBusy=true;final int token=generation;final String target=base;parkingWorker.execute(()->{try{JSONObject result=SignalClient.read(target,"/api/parking",400);ui.post(()->{if(running&&token==generation){parking=result;parkingAt=SystemClock.elapsedRealtime();pushParking();}});}catch(Exception ignored){ui.post(()->{if(running&&token==generation){parking=null;parkingAt=0;pushParking();}});}finally{ui.post(()->parkingBusy=false);}});}
 private void pollCalibration(){calibrationBusy=true;final int token=generation;final String target=base;calibrationWorker.execute(()->{JSONArray result=new JSONArray();for(int i=0;i<4;i++){try{JSONArray k=SignalClient.read(target,"/api/parking/calibration?sensor="+i,500).optJSONArray("knots");result.put(k==null?JSONObject.NULL:k);}catch(Exception e){result.put(JSONObject.NULL);}}ui.post(()->{calibrationBusy=false;if(running&&token==generation){curves=result;pushParking();}});});}
 private void js(String code){if(loaded&&bar!=null)bar.evaluateJavascript(code,null);}
 private void pushSignals(){js("receiveSignals(JSON.parse("+JSONObject.quote(signals.toString())+"),"+(signalAt>0)+")");}
 private void pushParking(){js("receiveParking(JSON.parse("+JSONObject.quote(parking==null?"null":parking.toString())+"),JSON.parse("+JSONObject.quote(curves.toString())+"),"+autoParking+")");}
 private int clamp(int v,int low,int high){return Math.max(low,Math.min(high,v));}
 private int compactPixels(DisplayMetrics dm){return Math.max(1,dm.heightPixels*clamp(prefs.getInt("bar_height",10),7,25)/100);}
 private boolean isBubble(){return "bubble".equals(visibility)&&!bubbleOpen;}
 private void resizeBar(){if(bar==null||params==null)return;DisplayMetrics dm=new DisplayMetrics();wm.getDefaultDisplay().getRealMetrics(dm);int compact=compactPixels(dm),width=dm.widthPixels*clamp(prefs.getInt("bar_width",100),40,100)/100,height=compact;
 int statusInset=0;int resource=getResources().getIdentifier("status_bar_height","dimen","android");if(!carplay&&resource>0)statusInset=getResources().getDimensionPixelSize(resource);
 android.graphics.Rect usable=new android.graphics.Rect();bar.getWindowVisibleDisplayFrame(usable);int available=Math.max(compact,dm.heightPixels-statusInset);if(usable.height()>compact&&usable.height()<available)available=usable.height();
 if(expanded)height=Math.min(available,compact+(fittedPanelDp>0?Math.round(fittedPanelDp*dm.density):Math.max(1,available-compact)));
 int fitLimit=Math.max(40,Math.round((available-compact)/dm.density));
 boolean bubble=isBubble();if(bubble){width=height=Math.round(48*dm.density);}
 int flags=(placeInput?0:WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE)|WindowManager.LayoutParams.FLAG_NOT_TOUCH_MODAL|(carplay?WindowManager.LayoutParams.FLAG_LAYOUT_IN_SCREEN:0);
 int gravity=Gravity.TOP|(bubble?Gravity.LEFT:Gravity.CENTER_HORIZONTAL);
 boolean changed=params.width!=width||params.height!=height||params.gravity!=gravity||params.flags!=flags;
 if(changed){params.width=width;params.height=height;params.gravity=gravity;params.flags=flags;try{wm.updateViewLayout(bar,params);}catch(RuntimeException e){removeBar();return;}}
 if(loaded){if(fitLimit!=lastFitLimit){lastFitLimit=fitLimit;js("setFitLimit("+fitLimit+")");}int dp=Math.round(compact/dm.density);if(dp!=lastCompactDp){lastCompactDp=dp;js("setCompactHeight("+dp+")");}if(bubble!=lastBubble){lastBubble=bubble;js("setBubble("+bubble+")");}}
 }
 private boolean lastBubble;private int fittedPanelDp=0,lastFitLimit=-1;
 private final class Host {
  @JavascriptInterface public void placeAction(String action,String token,String note){ui.post(()->placeRequest(action,token,note));}
  @JavascriptInterface public void placeKeyboard(boolean enabled){ui.post(()->{placeInput=enabled;resizeBar();if(bar!=null){android.view.inputmethod.InputMethodManager im=getSystemService(android.view.inputmethod.InputMethodManager.class);if(enabled){bar.requestFocus();}else if(im!=null){im.hideSoftInputFromWindow(bar.getWindowToken(),0);}}});}
  @JavascriptInterface public void openBubble(){ui.post(()->{bubbleOpen=true;resizeBar();});}
  @JavascriptInterface public void minimiseBubble(){ui.post(()->{if("bubble".equals(visibility)){bubbleOpen=false;expanded=false;js("resetBar()");resizeBar();}});}
  @JavascriptInterface public void fitHeight(int dp){ui.post(()->{if(expanded){fittedPanelDp=Math.max(40,Math.min(4000,dp));resizeBar();}});}
  @JavascriptInterface public void expand(boolean value){ui.post(()->{expanded=value;fittedPanelDp=0;resizeBar();});}
  @JavascriptInterface public void saveSelection(String json){if(json.length()>16000)return;try{JSONArray a=new JSONArray(json);if(a.length()>128)return;for(int i=0;i<a.length();i++){if(!(a.get(i) instanceof String)||a.getString(i).length()>128)return;}prefs.edit().putString("bar_selection",a.toString()).apply();}catch(Exception ignored){}}
  @JavascriptInterface public void dimensions(int width,int compact,int full){ui.post(()->{prefs.edit().putInt("bar_width",clamp(width,40,100)).putInt("bar_height",clamp(compact,7,25)).putInt("bar_expanded",clamp(full,30,80)).apply();resizeBar();});}
  @JavascriptInterface public void autoParking(boolean enabled){ui.post(()->{autoParking=enabled;prefs.edit().putBoolean("overlay",enabled).apply();});}
  @JavascriptInterface public void settings(){ui.post(()->{Intent i=new Intent(TelemetryService.this,MainActivity.class).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK|Intent.FLAG_ACTIVITY_SINGLE_TOP);try{startActivity(i);}catch(RuntimeException ignored){}});}
  @JavascriptInterface public void close(){ui.post(()->{prefs.edit().putBoolean("telemetry_requested",false).apply();stopSelf();});}
 }
 @android.annotation.SuppressLint("SetJavaScriptEnabled")
 private void createBar(){try{
  wm=getSystemService(WindowManager.class);WebView view=new WebView(this);bar=view;loaded=false;view.setBackgroundColor(Color.TRANSPARENT);view.getSettings().setJavaScriptEnabled(true);view.getSettings().setAllowFileAccess(false);view.getSettings().setAllowContentAccess(false);view.getSettings().setBlockNetworkLoads(true);view.addJavascriptInterface(new Host(),"BarHost");
  view.setWebViewClient(new WebViewClient(){@Override public boolean shouldOverrideUrlLoading(WebView v,WebResourceRequest r){return true;}@Override public void onPageFinished(WebView v,String url){if(bar!=v||!url.equals("file:///android_asset/telemetry-bar.html"))return;loaded=true;String selection=prefs.getString("bar_selection","null");String cached=prefs.getString("bar_catalogue","{}");js("initialise(JSON.parse("+JSONObject.quote(selection)+"),JSON.parse("+JSONObject.quote(cached)+"),"+prefs.getInt("bar_width",100)+","+prefs.getInt("bar_height",10)+","+prefs.getInt("bar_expanded",55)+","+autoParking+")");lastBubble=!isBubble();resizeBar();pushSignals();pushParking();}});
  DisplayMetrics dm=new DisplayMetrics();wm.getDefaultDisplay().getRealMetrics(dm);params=new WindowManager.LayoutParams(dm.widthPixels*clamp(prefs.getInt("bar_width",100),40,100)/100,compactPixels(dm),WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE|WindowManager.LayoutParams.FLAG_NOT_TOUCH_MODAL|WindowManager.LayoutParams.FLAG_LAYOUT_IN_SCREEN,PixelFormat.TRANSLUCENT);params.gravity=Gravity.TOP|Gravity.CENTER_HORIZONTAL;
  wm.addView(view,params);view.loadUrl("file:///android_asset/telemetry-bar.html");
 }catch(RuntimeException e){removeBar();}}
 private void removeBar(){placeInput=false;loaded=false;expanded=false;lastCompactDp=-1;lastFitLimit=-1;fittedPanelDp=0;lastBubble=false;bubbleOpen=false;if(bar!=null){try{if(wm!=null)wm.removeView(bar);}catch(RuntimeException ignored){}bar.destroy();bar=null;}params=null;}
 @Override public void onConfigurationChanged(Configuration config){super.onConfigurationChanged(config);resizeBar();}
 @Override public void onDestroy(){running=false;generation++;ui.removeCallbacks(tick);removeBar();placesWorker.shutdownNow();recoveryWorker.shutdownNow();signalWorker.shutdownNow();parkingWorker.shutdownNow();calibrationWorker.shutdownNow();super.onDestroy();}
}
