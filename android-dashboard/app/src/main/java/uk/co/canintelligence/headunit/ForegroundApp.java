package uk.co.canintelligence.headunit;
import android.app.AppOpsManager;
import android.app.usage.*;
import android.content.*;
import android.os.Process;
final class ForegroundApp {
 private final Context context; private long cursor; private String current="";
 ForegroundApp(Context c){context=c;}
 static boolean allowed(Context c){AppOpsManager a=c.getSystemService(AppOpsManager.class);return a!=null&&a.unsafeCheckOpNoThrow(AppOpsManager.OPSTR_GET_USAGE_STATS,Process.myUid(),c.getPackageName())==AppOpsManager.MODE_ALLOWED;}
 String read(){if(!allowed(context)){current="";cursor=0;return current;}try{long now=System.currentTimeMillis();UsageStatsManager u=context.getSystemService(UsageStatsManager.class);UsageEvents events=u.queryEvents(cursor==0?now-86400000L:Math.min(cursor,now),now);UsageEvents.Event e=new UsageEvents.Event();while(events.hasNextEvent()){events.getNextEvent(e);if(e.getEventType()==UsageEvents.Event.ACTIVITY_RESUMED)current=e.getPackageName();else if(e.getEventType()==UsageEvents.Event.ACTIVITY_PAUSED&&current.equals(e.getPackageName()))current="";}cursor=now;return current;}catch(RuntimeException e){return "";}}
}
