package uk.co.canintelligence.headunit;
import android.app.*;
import android.app.job.*;
import android.content.*;
import android.os.Build;
import java.util.concurrent.*;
public class UpdateJob extends JobService{
 private static final int ID=8091;private ExecutorService worker;private volatile int generation;
 static void schedule(Context c){JobScheduler s=c.getSystemService(JobScheduler.class);if(s==null)return;if(!c.getSharedPreferences("headunit",MODE_PRIVATE).getBoolean("auto_updates",true)){s.cancel(ID);return;}if(s.getPendingJob(ID)!=null)return;s.schedule(new JobInfo.Builder(ID,new ComponentName(c,UpdateJob.class)).setRequiredNetworkType(JobInfo.NETWORK_TYPE_ANY).setPeriodic(UpdateManager.INTERVAL).setPersisted(true).build());}
 @Override public boolean onStartJob(JobParameters p){final int token=++generation;final ExecutorService executor=Executors.newSingleThreadExecutor();worker=executor;executor.execute(()->{boolean retry=false;try{if(getSharedPreferences("headunit",MODE_PRIVATE).getBoolean("auto_updates",true)){UpdateManager.Release r=UpdateManager.find(this);if(r!=null&&token==generation&&(Build.VERSION.SDK_INT<33||checkSelfPermission(android.Manifest.permission.POST_NOTIFICATIONS)==android.content.pm.PackageManager.PERMISSION_GRANTED)){NotificationManager nm=getSystemService(NotificationManager.class);nm.createNotificationChannel(new NotificationChannel("updates","Software updates",NotificationManager.IMPORTANCE_LOW));PendingIntent open=PendingIntent.getActivity(this,0,new Intent(this,MainActivity.class),PendingIntent.FLAG_IMMUTABLE);nm.notify(ID,new Notification.Builder(this,"updates").setSmallIcon(android.R.drawable.stat_sys_download_done).setContentTitle("CAN Intelligence "+r.version+" available").setContentText("Open the app and check for updates when parked").setContentIntent(open).setAutoCancel(true).build());}}}catch(Exception e){retry=true;}if(token==generation)jobFinished(p,retry);executor.shutdown();});return true;}
 @Override public boolean onStopJob(JobParameters p){generation++;if(worker!=null)worker.shutdownNow();return true;}
}
