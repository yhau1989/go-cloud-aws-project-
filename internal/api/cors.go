package api

import "net/http"

// devOrigin is the only browser origin allowed to call the API outside
// production. A wildcard would hand any page on the internet the ability to use
// a visitor's token.
const devOrigin = "http://localhost:3000"

// cors answers preflights and tags responses for the local front end. It is only
// wired in when the deployment is not production.
func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Origin") == devOrigin {
			w.Header().Set("Access-Control-Allow-Origin", devOrigin)
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST")
			w.Header().Set("Access-Control-Allow-Headers", "authorization, content-type, x-request-id")
			w.Header().Set("Access-Control-Max-Age", "600")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
