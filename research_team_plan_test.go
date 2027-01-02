package main
import("strings";"testing")
func TestResearchNegativeEvidence(t *testing.T){
 if !researchHasNoEvidence("find",map[string]any{"matches":[]any{}}){t.Fatal("empty document search counted as progress")}
 if researchHasNoEvidence("find",map[string]any{"matches":[]any{"excerpt"}}){t.Fatal("useful match discarded")}
 if !researchHasNoEvidence("evidence_field",[]map[string]any{}){t.Fatal("empty evidence counted")}
}
func TestResearchErrorCategoryDoesNotReturnProviderText(t *testing.T){
 body:=strings.NewReader(`{"error":{"message":"secret-key-like-text invalid response_format json_schema"}}`)
 if got:=researchHTTPErrorCategory(body);got!="structured_output"{t.Fatalf("unexpected classification %q",got)}
}
