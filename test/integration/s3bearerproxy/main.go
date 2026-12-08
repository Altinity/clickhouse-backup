//go:build integration

// s3bearerproxy - S3 reverse proxy for TestS3AuthorizationTokenFile, MinIO can't validate bearer tokens, so the proxy
// accepts only `Authorization: Bearer <current token>` and re-signs the request with SigV4 for MinIO; after
// -rotate-after UploadPart requests it writes a new token into -token-file and revokes the old one
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

type stats struct {
	Requests     int            `json:"requests"`
	Rejected     int            `json:"rejected"`
	SigV4        int            `json:"sigv4"`
	Rotations    int            `json:"rotations"`
	UploadParts  map[string]int `json:"upload_parts"`
	CurrentToken string         `json:"current_token"`
}

func main() {
	listen := flag.String("listen", ":9443", "TLS listen address")
	upstream := flag.String("upstream", "https://minio:9000", "S3 endpoint")
	accessKey := flag.String("access-key", "access_key", "upstream access key")
	secretKey := flag.String("secret-key", "it_is_my_super_secret_key", "upstream secret key")
	tokenFile := flag.String("token-file", "/tmp/s3_token", "token file shared with clickhouse-backup")
	statsFile := flag.String("stats-file", "/tmp/s3bearerproxy.json", "stats are written here after every request")
	rotateAfter := flag.Int("rotate-after", 3, "rotate the token after so many UploadPart requests, 0 disables rotation")
	flag.Parse()

	upstreamURL, err := url.Parse(*upstream)
	if err != nil {
		log.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	signer := v4.NewSigner()
	creds := aws.Credentials{AccessKeyID: *accessKey, SecretAccessKey: *secretKey}

	var mu sync.Mutex
	st := stats{UploadParts: map[string]int{}}
	partsWithToken := 0
	writeToken := func(token string) {
		tmp := *tokenFile + ".tmp"
		if err := os.WriteFile(tmp, []byte(token+"\n"), 0600); err != nil {
			log.Fatal(err)
		}
		if err := os.Rename(tmp, *tokenFile); err != nil {
			log.Fatal(err)
		}
		st.CurrentToken = token
	}
	writeStats := func() {
		data, _ := json.Marshal(st)
		_ = os.WriteFile(*statsFile, data, 0644)
	}
	writeToken("token-1")
	writeStats()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		st.Requests++
		authorization := r.Header.Values("Authorization")
		if len(authorization) > 0 && strings.HasPrefix(authorization[0], "AWS4-HMAC-SHA256") {
			st.SigV4++
		}
		if len(authorization) != 1 || authorization[0] != "Bearer "+st.CurrentToken {
			st.Rejected++
			writeStats()
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>invalid bearer token</Message></Error>`)
			return
		}
		if r.Method == http.MethodPut && r.URL.Query().Has("partNumber") && r.URL.Query().Has("uploadId") {
			st.UploadParts[st.CurrentToken]++
			partsWithToken++
			if *rotateAfter > 0 && partsWithToken >= *rotateAfter {
				// the request in hand is forwarded, the next ones with the old token are rejected
				partsWithToken = 0
				st.Rotations++
				writeToken(fmt.Sprintf("token-%d", st.Rotations+1))
			}
		}
		writeStats()
		mu.Unlock()

		outURL := *upstreamURL
		outURL.Path = r.URL.Path
		outURL.RawPath = r.URL.RawPath
		outURL.RawQuery = r.URL.RawQuery
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outReq.ContentLength = r.ContentLength
		for name, values := range r.Header {
			switch http.CanonicalHeaderKey(name) {
			case "Authorization", "X-Amz-Date", "X-Amz-Content-Sha256", "X-Amz-Security-Token", "Accept-Encoding", "Content-Length":
				continue
			}
			outReq.Header[name] = values
		}
		outReq.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
		if err := signer.SignHTTP(context.Background(), creds, outReq, "UNSIGNED-PAYLOAD", "s3", "us-east-1", time.Now()); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		resp, err := client.Do(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for name, values := range resp.Header {
			w.Header()[name] = values
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	// self-signed certificate, clickhouse-backup runs with s3.disable_cert_verification: true
	srv := httptest.NewUnstartedServer(handler)
	srv.Listener = listener
	srv.StartTLS()
	log.Printf("s3bearerproxy listen %s upstream %s", srv.URL, *upstream)
	select {}
}
