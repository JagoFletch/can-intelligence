package uk.co.canintelligence.headunit;
import android.app.*;
import android.content.*;
import android.content.pm.*;
import android.net.Uri;
import android.os.*;
import android.provider.Settings;
import java.io.*;
import java.net.*;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.concurrent.*;
import org.json.*;

final class UpdateManager {
 static final String REPO="JagoFletch/can-intelligence";
 static final String FEED="https://api.github.com/repos/"+REPO+"/releases?per_page=100";
 static final long INTERVAL=6*60*60*1000L;
 static final String APK="can-intelligence-head-unit.apk", META="android-update.json";
 private final Activity activity;private final ExecutorService worker=Executors.newSingleThreadExecutor();private boolean busy,closed; private android.widget.TextView statusView; private android.widget.ProgressBar progress; private android.widget.Button checkButton; private final SharedPreferences prefs; private static final int INSTALL_REQUEST=8093;
 UpdateManager(Activity a){activity=a;prefs=a.getSharedPreferences("headunit",Context.MODE_PRIVATE);}
 void attach(android.widget.TextView status,android.widget.ProgressBar bar,android.widget.Button button){statusView=status;progress=bar;checkButton=button;refreshInstalled();}
 void refreshInstalled(){try{long code=installed(activity),pending=prefs.getLong("pending_install_code",0);if(pending>0&&code>=pending){prefs.edit().remove("pending_install_code").remove("pending_install_version").apply();setStatus("Update installed successfully",false,-1);}else if(pending>0&&!busy){setStatus("Installation not confirmed • v"+prefs.getString("pending_install_version","")+"",false,-1);}else if(!busy&&statusView!=null&&statusView.length()==0)setStatus("Ready to check for updates",false,-1);}catch(Exception ignored){}}
 void installResult(int request,int result){if(request!=INSTALL_REQUEST)return;refreshInstalled();try{if(installed(activity)<prefs.getLong("pending_install_code",0)){prefs.edit().remove("pending_install_code").remove("pending_install_version").apply();setStatus("Update not installed • check again to retry",false,-1);}}catch(Exception ignored){}}
 private void setStatus(String message,boolean active,int percent){if(closed||statusView==null)return;String version="Unknown";try{version=activity.getPackageManager().getPackageInfo(activity.getPackageName(),0).versionName;}catch(Exception ignored){}statusView.setText("Installed version: "+version+"\n"+message);progress.setVisibility(active?android.view.View.VISIBLE:android.view.View.GONE);progress.setIndeterminate(active&&percent<0);if(percent>=0)progress.setProgress(percent);checkButton.setEnabled(!active);}
 private void report(String message,int percent){activity.runOnUiThread(()->setStatus(message,true,percent));}
 static final class Release { final long code; final String version,notes,apk,hash; Release(long c,String v,String n,String a,String h){code=c;version=v;notes=n;apk=a;hash=h;} }
 static long installed(Context c)throws Exception{return c.getPackageManager().getPackageInfo(c.getPackageName(),0).getLongVersionCode();}
 static HttpURLConnection connect(String url)throws Exception {
  URL u=new URL(url);for(int i=0;i<5;i++){String host=u.getHost();if(!"https".equals(u.getProtocol())||u.getUserInfo()!=null||!(host.equals("api.github.com")||host.equals("github.com")||host.equals("release-assets.githubusercontent.com")||host.equals("objects.githubusercontent.com")))throw new IOException("Untrusted update URL");
   HttpURLConnection c=(HttpURLConnection)u.openConnection();c.setConnectTimeout(30000);c.setReadTimeout(60000);c.setInstanceFollowRedirects(false);c.setRequestProperty("User-Agent","CAN-Intelligence-Android");int status=c.getResponseCode();if(status>=300&&status<400){String next=c.getHeaderField("Location");c.disconnect();if(next==null)throw new IOException("Missing redirect");u=new URL(u,next);continue;}if(status!=200){c.disconnect();throw new IOException("GitHub HTTP "+status);}return c;
  }throw new IOException("Too many redirects");
 }
 static String read(String url,int limit)throws Exception {HttpURLConnection c=connect(url);try(InputStream in=c.getInputStream();ByteArrayOutputStream out=new ByteArrayOutputStream()){byte[] b=new byte[8192];int n;while((n=in.read(b))!=-1){if(out.size()+n>limit)throw new IOException("Response too large");out.write(b,0,n);}return out.toString("UTF-8");}finally{c.disconnect();}}
 static Release find(Context context)throws Exception {
  JSONArray releases=new JSONArray(read(FEED,2*1024*1024));long current=installed(context);Release best=null;
  boolean dev=context.getSharedPreferences("headunit",Context.MODE_PRIVATE).getBoolean("dev_updates",false);
  for(int i=0;i<releases.length();i++){JSONObject r=releases.getJSONObject(i);String tag=r.optString("tag_name");if(!tag.startsWith("android-v")||r.optBoolean("draft")||(!dev&&r.optBoolean("prerelease")))continue;
   JSONArray assets=r.optJSONArray("assets");if(assets==null)continue;String manifest=null,apk=null;String prefix="https://github.com/"+REPO+"/releases/download/"+tag+"/";
   for(int k=0;k<assets.length();k++){JSONObject a=assets.getJSONObject(k);String url=a.optString("browser_download_url");if(a.optString("name").equals(META)&&url.equals(prefix+META))manifest=url;if(a.optString("name").equals(APK)&&url.equals(prefix+APK))apk=url;}
   if(manifest==null||apk==null)continue;
   JSONObject m=new JSONObject(read(manifest,16384));long code=m.getLong("versionCode");String version=m.getString("versionName"),hash=m.getString("sha256");if(!context.getPackageName().equals(m.optString("packageName"))||!hash.matches("[0-9a-fA-F]{64}")||!tag.equals("android-v"+version)||code<=current)continue;
   if(best==null||code>best.code)best=new Release(code,version,r.optString("body",""),apk,hash);
  }return best;
 }
 void check(boolean manual){if(closed||busy)return;SharedPreferences prefs=activity.getSharedPreferences("headunit",Context.MODE_PRIVATE);if(!manual&&(!prefs.getBoolean("auto_updates",true)||System.currentTimeMillis()-prefs.getLong("last_update_check",0)<INTERVAL))return;busy=true;setStatus("Checking GitHub for updates…",true,-1);worker.execute(()->{try{Release r=find(activity);prefs.edit().putLong("last_update_check",System.currentTimeMillis()).apply();activity.runOnUiThread(()->{busy=false;if(!visible())return;if(r==null){setStatus("You have the latest available release",false,-1);return;}setStatus("Update available: v"+r.version,false,-1);show(r);});}catch(Exception e){activity.runOnUiThread(()->{busy=false;if(visible())setStatus("Update check failed: "+e.getMessage(),false,-1);});}});}
 private boolean visible(){return !closed&&!activity.isFinishing()&&!activity.isDestroyed()&&activity.getWindow().getDecorView().isShown();}
 private void toast(String s){android.widget.Toast.makeText(activity,s,android.widget.Toast.LENGTH_LONG).show();}
 private void show(Release r){new AlertDialog.Builder(activity).setTitle("CAN Intelligence "+r.version+" available").setMessage("Park safely before updating. Installation will temporarily stop the telemetry bar.\n\n"+r.notes.substring(0,Math.min(2500,r.notes.length()))).setNegativeButton("Later",null).setPositiveButton("Download and install",(d,w)->download(r)).show();}
 private void download(Release r){if(busy||closed)return;if(!activity.getPackageManager().canRequestPackageInstalls()){new AlertDialog.Builder(activity).setTitle("Allow app installation").setMessage("Enable installation from this app, then return and check for updates again.").setPositiveButton("Open settings",(d,w)->activity.startActivity(new Intent(Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,Uri.parse("package:"+activity.getPackageName())))).setNegativeButton("Cancel",null).show();return;}busy=true;setStatus("Downloading v"+r.version+"…",true,-1);worker.execute(()->{File file=new File(activity.getCacheDir(),"android-update.apk"),temp=new File(activity.getCacheDir(),"android-update.part");try{HttpURLConnection c=connect(r.apk);long length=c.getContentLengthLong();MessageDigest digest=MessageDigest.getInstance("SHA-256");try(InputStream in=c.getInputStream();FileOutputStream out=new FileOutputStream(temp)){byte[] b=new byte[8192];int n,total=0,lastPercent=-1;while((n=in.read(b))!=-1){total+=n;if(total>50*1024*1024)throw new IOException("APK too large");digest.update(b,0,n);out.write(b,0,n);int percent=length>0?(int)Math.min(100,100L*total/length):-1;if(percent!=lastPercent){lastPercent=percent;report("Downloading v"+r.version+" • "+percent+"%",percent); }}}finally{c.disconnect();}report("Verifying checksum and signing certificate…",-1);StringBuilder hex=new StringBuilder();for(byte b:digest.digest())hex.append(String.format(java.util.Locale.ROOT,"%02x",b&255));if(!hex.toString().equalsIgnoreCase(r.hash))throw new IOException("APK checksum mismatch");
  // Android's archive parser expects an APK filename. Only expose the final file after verification.
  File archive=new File(activity.getCacheDir(),"android-update-verify.apk");
  if(archive.exists()&&!archive.delete())throw new IOException("Cannot replace verification file");
  if(!temp.renameTo(archive))throw new IOException("Cannot prepare APK for verification");
  try{
   PackageManager pm=activity.getPackageManager();PackageInfo candidate=pm.getPackageArchiveInfo(archive.getAbsolutePath(),PackageManager.GET_SIGNING_CERTIFICATES);PackageInfo existing=pm.getPackageInfo(activity.getPackageName(),PackageManager.GET_SIGNING_CERTIFICATES);
   if(candidate==null)throw new IOException("Android could not parse downloaded APK");
   if(!existing.packageName.equals(candidate.packageName))throw new IOException("APK package name differs from installed application");
   if(candidate.getLongVersionCode()!=r.code)throw new IOException("APK version code "+candidate.getLongVersionCode()+" differs from release metadata "+r.code);
   if(r.code<=existing.getLongVersionCode())throw new IOException("Update is not newer than installed version");
   Signature[] next=candidate.signingInfo==null?null:candidate.signingInfo.getApkContentsSigners(),current=existing.signingInfo==null?null:existing.signingInfo.getApkContentsSigners();
   // Some vendor Android builds omit SigningInfo for archived packages.
   // Fall back to the legacy package-manager signature API, never to an unchecked install.
   if(next==null||next.length==0){PackageInfo legacy=pm.getPackageArchiveInfo(archive.getAbsolutePath(),PackageManager.GET_SIGNATURES);next=legacy==null?null:legacy.signatures;}
   if(current==null||current.length==0){PackageInfo legacy=pm.getPackageInfo(activity.getPackageName(),PackageManager.GET_SIGNATURES);current=legacy.signatures;}
   if(next==null||next.length==0)throw new IOException("Downloaded APK certificate unavailable using both Android APIs");
   if(current==null||current.length==0)throw new IOException("Installed app certificate unavailable using both Android APIs");
   if(next==null||current==null||next.length==0||current.length==0)throw new IOException("Missing APK signing certificates");
   if(next.length!=current.length||!new java.util.HashSet<>(Arrays.asList(next)).equals(new java.util.HashSet<>(Arrays.asList(current))))throw new IOException("APK signing certificate differs from installed application");
   if(file.exists()&&!file.delete())throw new IOException("Cannot replace cached APK");
   if(!archive.renameTo(file))throw new IOException("Cannot store verified APK");
  }finally{archive.delete();}
  activity.runOnUiThread(()->{busy=false;if(!visible())return;setStatus("v"+r.version+" downloaded and verified • ready to install",false,-1);new AlertDialog.Builder(activity).setTitle("Update verified").setMessage("Install now only while parked. Android will request confirmation.").setNegativeButton("Later",null).setPositiveButton("Install",(d,w)->{try{Intent intent=new Intent(Intent.ACTION_VIEW);intent.setDataAndType(Uri.parse("content://"+activity.getPackageName()+".updates/android-update.apk"),"application/vnd.android.package-archive");intent.addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION);intent.putExtra(Intent.EXTRA_RETURN_RESULT,true);prefs.edit().putLong("pending_install_code",r.code).putString("pending_install_version",r.version).commit();setStatus("Waiting for Android to install v"+r.version+"…",false,-1);activity.startActivityForResult(intent,INSTALL_REQUEST);}catch(RuntimeException e){prefs.edit().remove("pending_install_code").remove("pending_install_version").apply();setStatus("Android installer unavailable",false,-1);}}).show();});
 }catch(Exception e){activity.runOnUiThread(()->{busy=false;if(visible())setStatus("Update not installed: "+e.getMessage(),false,-1);});}finally{temp.delete();}});}
 void close(){closed=true;worker.shutdownNow();}
}
