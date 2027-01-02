package main
import("bytes";"crypto/aes";"crypto/cipher";"crypto/rand";"encoding/json";"errors";"io";"os";"path/filepath";"sync")
var credentialKeyMu sync.Mutex
var credentialMagic=[]byte("CAN-CREDENTIALS-1\n")
func credentialKey(dir string,create bool)([]byte,error){
 credentialKeyMu.Lock();defer credentialKeyMu.Unlock()
 path:=filepath.Join(dir,".credential-key")
 f,err:=os.Open(path)
 if os.IsNotExist(err)&&create{
  key:=make([]byte,32);if _,err=rand.Read(key);err!=nil{return nil,err}
  tmp,e:=os.CreateTemp(dir,".key-");if e!=nil{return nil,e};defer os.Remove(tmp.Name());defer tmp.Close()
  if _,e=tmp.Write(key);e!=nil{return nil,e};if e=tmp.Sync();e!=nil{return nil,e};if e=tmp.Close();e!=nil{return nil,e}
  // Never overwrite an existing encryption key.
  if e=os.Link(tmp.Name(),path);e!=nil&&!os.IsExist(e){return nil,e}
  f,err=os.Open(path)
 }
 if err!=nil{return nil,err};defer f.Close()
 info,err:=f.Stat();if err!=nil||!info.Mode().IsRegular()||info.Mode().Perm()!=0600||info.Size()!=32{return nil,errors.New("Credential encryption key unavailable")}
 return io.ReadAll(io.LimitReader(f,33))
}
func credentialCipher(path string,create bool)(cipher.AEAD,error){
 key,err:=credentialKey(filepath.Dir(path),create);if err!=nil{return nil,err}
 block,err:=aes.NewCipher(key);if err!=nil{return nil,err};return cipher.NewGCM(block)
}
func encryptProviderConfig(path string,c researchProviderConfig)([]byte,error){
 plain,err:=json.Marshal(c);if err!=nil{return nil,err}
 a,err:=credentialCipher(path,true);if err!=nil{return nil,err}
 nonce:=make([]byte,a.NonceSize());if _,err=rand.Read(nonce);err!=nil{return nil,err}
 out:=append(append([]byte{},credentialMagic...),nonce...)
 return a.Seal(out,nonce,plain,[]byte(filepath.Base(path))),nil
}
func decodeProviderConfig(path string,raw []byte)(researchProviderConfig,error){
 var c researchProviderConfig
 if bytes.HasPrefix(raw,credentialMagic){
  a,err:=credentialCipher(path,false);if err!=nil{return c,err}
  data:=raw[len(credentialMagic):];if len(data)<a.NonceSize()+a.Overhead(){return c,errors.New("Invalid encrypted credentials")}
  raw,err=a.Open(nil,data[:a.NonceSize()],data[a.NonceSize():],[]byte(filepath.Base(path)));if err!=nil{return c,errors.New("Credential authentication failed")}
 }
 d:=json.NewDecoder(bytes.NewReader(raw));d.DisallowUnknownFields()
 if d.Decode(&c)!=nil||d.Decode(new(any))!=io.EOF{return c,errors.New("Invalid provider configuration")}
 return c,nil
}
func migrateProviderCredentials()error{
 path:=researchProviderConfigPath();if path==""{return nil}
 for _,p:=range []string{path,extraProviderPath("groq"),extraProviderPath("google")}{
  if p==""{continue}
  f,err:=os.Open(p);if os.IsNotExist(err){continue};if err!=nil{return err}
  raw,err:=io.ReadAll(io.LimitReader(f,8193));f.Close();if err!=nil||len(raw)>8192{return errors.New("Credential migration unavailable")}
  if bytes.HasPrefix(raw,credentialMagic){continue}
  c,err:=readResearchProviderConfig(p);if err!=nil{return err}
  if err=saveResearchProviderConfig(p,c);err!=nil{return err}
 }
 // Legacy environment-file credentials are not rewritten by this daemon;
 // saving the configured provider overrides them with the encrypted store.
 return nil
}
