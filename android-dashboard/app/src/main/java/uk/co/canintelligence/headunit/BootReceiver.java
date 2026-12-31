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
  try{context.startForegroundService(new Intent(context,TelemetryService.class).putExtra("base",base).putExtra("overlay",p.getBoolean("overlay",false)&&Settings.canDrawOverlays(context)));}catch(RuntimeException ignored){}
 }
}
