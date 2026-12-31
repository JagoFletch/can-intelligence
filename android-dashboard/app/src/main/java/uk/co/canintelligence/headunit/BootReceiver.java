package uk.co.canintelligence.headunit;
import android.content.*;
import android.os.Build;
import android.provider.Settings;
public class BootReceiver extends BroadcastReceiver {
 @Override public void onReceive(Context context,Intent intent){
  if(!Intent.ACTION_BOOT_COMPLETED.equals(intent.getAction())&&!Intent.ACTION_MY_PACKAGE_REPLACED.equals(intent.getAction()))return;
  // Android 15 prohibits starting dataSync foreground services at boot
  // for applications targeting API 35. This head unit runs Android 10.
  if(Build.VERSION.SDK_INT>=35)return;
  SharedPreferences p=context.getSharedPreferences("headunit",Context.MODE_PRIVATE);
  String base=p.getString("base","");
  if(!p.getBoolean("boot",true))return;
  p.edit().putBoolean("telemetry_requested",true).putString("startup_status","Received "+intent.getAction()).apply();
  ensure(context);
 }
 static void ensure(Context context){
  SharedPreferences p=context.getSharedPreferences("headunit",Context.MODE_PRIVATE);
  if(!p.getBoolean("boot",true)||!p.getBoolean("telemetry_requested",true)||!Settings.canDrawOverlays(context))return;
  try{context.startForegroundService(new Intent(context,TelemetryService.class).setAction("ensure").putExtra("base",p.getString("base","")).putExtra("overlay",p.getBoolean("overlay",false)));}catch(RuntimeException e){p.edit().putString("startup_status","Startup blocked: "+e.getClass().getSimpleName()).apply();}
 }
}
