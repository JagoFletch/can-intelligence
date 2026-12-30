package uk.co.canintelligence.headunit;
import android.app.Activity;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.webkit.WebView;
import android.widget.*;
import android.view.View;
import android.graphics.Color;
import java.net.*;
import java.io.*;
import java.util.concurrent.*;
import org.json.*;

public class MainActivity extends Activity {
 private final Handler ui=new Handler(Looper.getMainLooper());
 private final ExecutorService worker=Executors.newSingleThreadExecutor();
 private WebView web; private EditText address; private TextView status;
 private volatile String base=""; private volatile int generation=0; private boolean running=false,busy=false,loaded=false;
 private volatile long nextSignals=0; private JSONArray curves=new JSONArray(); private long lastGood=0; private volatile long nextCalibration=0;
 private final Runnable tick=new Runnable(){public void run(){if(!running)return;if(android.os.SystemClock.elapsedRealtime()-lastGood>1000)render("null",curves.toString());if(loaded&&!busy&&!base.isEmpty())poll();ui.postDelayed(this,250);}};
 @Override public void onCreate(Bundle b){super.onCreate(b); LinearLayout root=new LinearLayout(this);root.setOrientation(1);root.setBackgroundColor(Color.rgb(16,21,27));
 LinearLayout bar=new LinearLayout(this);address=new EditText(this);address.setSingleLine(true);address.setTextColor(Color.WHITE);address.setHintTextColor(Color.LTGRAY);address.setHint("Pi hostname or IP");address.setText(getPreferences(0).getString("host",""));bar.addView(address,new LinearLayout.LayoutParams(0,-2,1));Button connect=new Button(this);connect.setText("Connect");bar.addView(connect);root.addView(bar);status=new TextView(this);status.setTextColor(Color.WHITE);root.addView(status);
 web=new WebView(this);web.setBackgroundColor(Color.rgb(16,21,27));web.getSettings().setJavaScriptEnabled(true);web.addJavascriptInterface(new Object(){@android.webkit.JavascriptInterface public void save(String value){if(value.length()<65536)getPreferences(0).edit().putString("layout",value).apply();}},"LocalSettings");web.getSettings().setAllowFileAccess(false);web.getSettings().setAllowContentAccess(false);web.setWebViewClient(new android.webkit.WebViewClient(){@Override public boolean shouldOverrideUrlLoading(WebView v,android.webkit.WebResourceRequest r){return true;} @Override public void onPageFinished(WebView v,String url){loaded=true;web.evaluateJavascript("loadSettings("+JSONObject.quote(getPreferences(0).getString("layout","{}"))+")",null);}});web.loadUrl("file:///android_asset/parking.html");root.addView(web,new LinearLayout.LayoutParams(-1,0,1));setContentView(root);connect.setOnClickListener(v->connect());if(address.length()>0)connect();}
 private void connect(){String host=address.getText().toString().trim();try{URI u=new URI(host.contains("://")?host:"http://"+host);if(!"http".equals(u.getScheme())||u.getHost()==null||u.getUserInfo()!=null||u.getQuery()!=null||u.getFragment()!=null||!(u.getPath().isEmpty()||u.getPath().equals("/")))throw new Exception();int port=u.getPort()==-1?8090:u.getPort();base=new URI("http",null,u.getHost(),port,null,null,null).toString();generation++;nextSignals=0;nextCalibration=0;curves=new JSONArray();lastGood=0;render("null","[]");getPreferences(0).edit().putString("host",host).apply();status.setText("Connecting to "+base);}catch(Exception e){status.setText("Enter a hostname or IP address");}}
 private JSONObject get(String url,int timeout)throws Exception{HttpURLConnection c=(HttpURLConnection)new URL(url).openConnection();c.setConnectTimeout(timeout);c.setReadTimeout(timeout);c.setInstanceFollowRedirects(false);try{if(c.getResponseCode()!=200)throw new IOException();try(InputStream in=c.getInputStream();ByteArrayOutputStream out=new ByteArrayOutputStream()){byte[] b=new byte[4096];int n;while((n=in.read(b))!=-1){out.write(b,0,n);if(out.size()>262144)throw new IOException();}return new JSONObject(out.toString("UTF-8"));}}finally{c.disconnect();}}
 private void poll(){busy=true;final String target=base;final int token=generation;worker.execute(()->{try{JSONObject data=get(target+"/api/parking",400);long received=android.os.SystemClock.elapsedRealtime();ui.post(()->{if(token!=generation||!running)return;lastGood=received;render(data.toString(),curves.toString());status.setText("Connected · "+target);});if(received>=nextSignals){nextSignals=received+500;try{JSONObject telemetry=get(target+"/api/telemetry",400);ui.post(()->{if(token==generation&&running&&loaded)web.evaluateJavascript("updateSignals(JSON.parse("+JSONObject.quote(telemetry.toString())+"))",null);});}catch(Exception ignored){}}if(received>=nextCalibration){JSONArray newCurves=new JSONArray();for(int i=0;i<4;i++){try{JSONArray k=get(target+"/api/parking/calibration?sensor="+i,400).optJSONArray("knots");newCurves.put(k==null?JSONObject.NULL:k);}catch(Exception e){newCurves.put(JSONObject.NULL);}}ui.post(()->{if(token==generation){curves=newCurves;nextCalibration=android.os.SystemClock.elapsedRealtime()+30000;}});}}catch(Exception e){ui.post(()->{if(token==generation&&running){lastGood=0;render("null",curves.toString());status.setText("Disconnected · retrying");}});}finally{ui.post(()->busy=false);}});}
 private void render(String data,String calibration){if(loaded)web.evaluateJavascript("updateParking(JSON.parse("+JSONObject.quote(data)+"),JSON.parse("+JSONObject.quote(calibration)+"))",null);}
 @Override protected void onStart(){super.onStart();running=true;ui.post(tick);}
 @Override protected void onStop(){running=false;lastGood=0;ui.removeCallbacks(tick);render("null",curves.toString());super.onStop();}
 @Override protected void onDestroy(){worker.shutdownNow();web.destroy();super.onDestroy();}
}