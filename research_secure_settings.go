package main
import(
 "context"
 "crypto/ecdsa"
 "crypto/elliptic"
 "crypto/rand"
 "crypto/tls"
 "crypto/x509"
 "crypto/x509/pkix"
 "encoding/pem"
 "errors"
 "log"
 "math/big"
 "net"
 "net/http"
 "os"
 "path/filepath"
 "strings"
 "sync"
 "time"
)
const researchSecurePort="8443"
type researchTLSAuthority struct{cert *x509.Certificate;key *ecdsa.PrivateKey;pem []byte;mu sync.Mutex;leaves map[string]*tls.Certificate}
func randomCertificateSerial()(*big.Int,error){return rand.Int(rand.Reader,new(big.Int).Lsh(big.NewInt(1),128))}
func loadResearchTLSAuthority(dir string)(*researchTLSAuthority,error){
 if err:=os.MkdirAll(dir,0700);err!=nil{return nil,err}
 info,err:=os.Stat(dir);if err!=nil||!info.IsDir()||info.Mode().Perm()!=0700{return nil,errors.New("Unsafe secure settings directory")}
 path:=filepath.Join(dir,"authority.pem")
 data,err:=os.ReadFile(path)
 if os.IsNotExist(err){
  key,e:=ecdsa.GenerateKey(elliptic.P256(),rand.Reader);if e!=nil{return nil,e}
  serial,e:=randomCertificateSerial();if e!=nil{return nil,e}
  now:=time.Now()
  template:=&x509.Certificate{SerialNumber:serial,Subject:pkix.Name{CommonName:"CAN Intelligence local settings CA"},NotBefore:now.Add(-time.Hour),NotAfter:now.AddDate(10,0,0),IsCA:true,BasicConstraintsValid:true,MaxPathLenZero:true,KeyUsage:x509.KeyUsageCertSign|x509.KeyUsageCRLSign}
  der,e:=x509.CreateCertificate(rand.Reader,template,template,&key.PublicKey,key);if e!=nil{return nil,e}
  raw,e:=x509.MarshalECPrivateKey(key);if e!=nil{return nil,e}
  data=append(pem.EncodeToMemory(&pem.Block{Type:"CERTIFICATE",Bytes:der}),pem.EncodeToMemory(&pem.Block{Type:"EC PRIVATE KEY",Bytes:raw})...)
  f,e:=os.OpenFile(path,os.O_WRONLY|os.O_CREATE|os.O_EXCL,0600);if e!=nil{return nil,e}
  if _,e=f.Write(data);e!=nil{f.Close();os.Remove(path);return nil,e};if e=f.Sync();e!=nil{f.Close();os.Remove(path);return nil,e};if e=f.Close();e!=nil{return nil,e}
 }else if err!=nil{return nil,err}
 info,err=os.Stat(path);if err!=nil||!info.Mode().IsRegular()||info.Mode().Perm()!=0600{return nil,errors.New("Unsafe local authority file")}
 certPEM,rest:=pem.Decode(data);keyPEM,_:=pem.Decode(rest)
 if certPEM==nil||keyPEM==nil{return nil,errors.New("Invalid local certificate authority")}
 cert,err:=x509.ParseCertificate(certPEM.Bytes);if err!=nil||!cert.IsCA{return nil,errors.New("Invalid local authority")}
 key,err:=x509.ParseECPrivateKey(keyPEM.Bytes);if err!=nil{return nil,err}
 return &researchTLSAuthority{cert:cert,key:key,pem:pem.EncodeToMemory(certPEM),leaves:map[string]*tls.Certificate{}},nil
}
func localResearchNames()([]string,[]net.IP){
 names:=[]string{"localhost","mileagepi","mileagepi.local"}
 if host,e:=os.Hostname();e==nil&&host!=""{names=append(names,host,host+".local")}
 ips:=[]net.IP{net.ParseIP("127.0.0.1"),net.ParseIP("::1")}
 if addresses,e:=net.InterfaceAddrs();e==nil{for _,addr:=range addresses{if ip,_,e:=net.ParseCIDR(addr.String());e==nil&&(ip.IsPrivate()||ip.IsLoopback()||ip.IsLinkLocalUnicast()){ips=append(ips,ip)}}}
 return names,ips
}
func(a *researchTLSAuthority) leaf()(*tls.Certificate,error){
 a.mu.Lock();defer a.mu.Unlock()
 names,ips:=localResearchNames();parts:=append([]string{},names...);for _,ip:=range ips{parts=append(parts,ip.String())};cache:=strings.Join(parts,",")
 if c:=a.leaves[cache];c!=nil&&c.Leaf!=nil&&time.Until(c.Leaf.NotAfter)>24*time.Hour{return c,nil}
 key,err:=ecdsa.GenerateKey(elliptic.P256(),rand.Reader);if err!=nil{return nil,err}
 serial,err:=randomCertificateSerial();if err!=nil{return nil,err}
 now:=time.Now();template:=&x509.Certificate{SerialNumber:serial,Subject:pkix.Name{CommonName:"CAN Intelligence secure settings"},NotBefore:now.Add(-time.Hour),NotAfter:now.AddDate(0,0,90),DNSNames:names,IPAddresses:ips,KeyUsage:x509.KeyUsageDigitalSignature,ExtKeyUsage:[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},BasicConstraintsValid:true}
 der,err:=x509.CreateCertificate(rand.Reader,template,a.cert,&key.PublicKey,a.key);if err!=nil{return nil,err}
 leaf,err:=x509.ParseCertificate(der);if err!=nil{return nil,err}
 result:=&tls.Certificate{Certificate:[][]byte{der,a.cert.Raw},PrivateKey:key,Leaf:leaf}
 a.leaves=map[string]*tls.Certificate{cache:result};return result,nil
}
func researchSecureLocalHost(req *http.Request)bool{
 host,port,err:=net.SplitHostPort(req.Host);if err!=nil||port!=researchSecurePort{return false}
 names,ips:=localResearchNames()
 for _,n:=range names{if strings.EqualFold(n,host){return true}}
 for _,ip:=range ips{if ip.Equal(net.ParseIP(host)){return true}}
 return false
}
func researchSecureAdmin(req *http.Request)bool{
 if req.TLS==nil||!researchSecureLocalHost(req){return false}
 host,_,err:=net.SplitHostPort(req.RemoteAddr);if err!=nil{return false}
 ip:=net.ParseIP(host);if ip==nil||!(ip.IsPrivate()||ip.IsLoopback()||ip.IsLinkLocalUnicast()){return false}
 if req.Header.Get("Forwarded")!=""||req.Header.Get("X-Forwarded-For")!=""||req.Header.Get("X-Forwarded-Host")!=""{return false}
 if req.Method==http.MethodPost&&req.Header.Get("Origin")!="https://"+req.Host{return false}
 return true
}
func startResearchSecureSettings(httpMux *http.ServeMux)*http.Server{
 // Root core owns only the CA. Credentials remain inside the isolated daemon.
 a,err:=loadResearchTLSAuthority("/var/lib/can-intelligence/secure-settings");if err!=nil{log.Print("Secure AI settings unavailable");return nil}
 httpMux.HandleFunc("/research-settings-ca.cer",func(w http.ResponseWriter,r *http.Request){
 if r.Method!=http.MethodGet{http.Error(w,"GET required",405);return}
 w.Header().Set("Content-Type","application/x-x509-ca-cert");w.Header().Set("Content-Disposition","attachment; filename=CAN-Intelligence-CA.cer");w.Header().Set("Cache-Control","no-store");_,_=w.Write(a.cert.Raw)
 })
 secure:=http.NewServeMux()
 secure.HandleFunc("/api/research/provider",proxyResearchProviderAdmin)
 secure.HandleFunc("/api/research/status",func(w http.ResponseWriter,r *http.Request){if r.Method!=http.MethodGet{http.Error(w,"GET required",405);return};proxyResearchStatus(w,r)})
 secure.HandleFunc("/",func(w http.ResponseWriter,r *http.Request){if r.URL.Path!="/"||r.Method!=http.MethodGet{http.NotFound(w,r);return};w.Header().Set("Content-Type","text/html; charset=utf-8");_,_=w.Write([]byte(researchSecurePage))})
 server:=&http.Server{Addr:":"+researchSecurePort,Handler:http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
 if !researchSecureAdmin(r){http.Error(w,"Direct local HTTPS access required",403);return}
 w.Header().Set("Cache-Control","no-store");w.Header().Set("X-Content-Type-Options","nosniff");w.Header().Set("Referrer-Policy","no-referrer");w.Header().Set("X-Frame-Options","DENY")
 w.Header().Set("Content-Security-Policy","default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'")
 secure.ServeHTTP(w,r)
 }),TLSConfig:&tls.Config{MinVersion:tls.VersionTLS12,GetCertificate:func(*tls.ClientHelloInfo)(*tls.Certificate,error){return a.leaf()}},ReadHeaderTimeout:3*time.Second,ReadTimeout:6*time.Second,WriteTimeout:8*time.Second,IdleTimeout:15*time.Second,MaxHeaderBytes:8192}
 // Failure to bind or initialise TLS is nonfatal to normal capture.
 go func(){if e:=server.ListenAndServeTLS("","");e!=nil&&!errors.Is(e,http.ErrServerClosed){log.Print("Secure AI settings listener unavailable")}}()
 return server
}
func stopResearchSecureSettings(server *http.Server){if server==nil{return};ctx,cancel:=context.WithTimeout(context.Background(),time.Second);defer cancel();_ = server.Shutdown(ctx);_ = server.Close()}
