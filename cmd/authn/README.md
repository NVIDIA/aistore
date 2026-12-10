Authentication Server (AuthN) provides a token-based secure access to AIStore.
It employs [JSON Web Tokens](https://github.com/golang-jwt/jwt) framework to grant access to resources:
buckets and objects. Please read a short [introduction to JWT](https://jwt.io/introduction/) for details.

Currently supported token signing methods:
- Symmetric hash-based message authentication (HMAC) using SHA256 hash.
- Asymmetric RSA-256 keys


Further details at [AuthN documentation](/docs/auth.md#iv-authn-service).
