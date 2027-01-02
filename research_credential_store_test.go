package main
import("bytes";"os";"path/filepath";"testing")
func TestEncryptedResearchCredentials(t *testing.T){
 dir:=t.TempDir();path:=filepath.Join(dir,"provider.json")
 c:=researchProviderConfig{Provider:"openrouter",Model:"example/model:free",Key:"synthetic-secret-never-plaintext"}
 if err:=saveResearchProviderConfig(path,c);err!=nil{t.Fatal(err)}
 raw,err:=os.ReadFile(path);if err!=nil{t.Fatal(err)}
 if bytes.Contains(raw,[]byte(c.Key))||!bytes.HasPrefix(raw,credentialMagic){t.Fatal("plaintext credentials")}
 actual,err:=readResearchProviderConfig(path);if err!=nil||actual!=c{t.Fatalf("credential round trip failed: %v",err)}
 raw[len(raw)-1]^=1;if err=os.WriteFile(path,raw,0600);err!=nil{t.Fatal(err)}
 if _,err=readResearchProviderConfig(path);err==nil{t.Fatal("tampering accepted")}
}
