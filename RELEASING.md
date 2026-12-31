# Releasing

Releases go to Maven Central. An upload isn't public until you press **Publish** on its website.
After that, the version can't be changed or removed.

Use Maven 3.9 or 3.10. The publishing plugin doesn't work with Maven 4 yet.

## Once, before the first release

1. **Account.** Sign in to [Maven Central](https://central.sonatype.com) with the GitHub account
   `itsakashp`. That normally gives you the `io.github.itsakashp` namespace right away. Check that
   it's listed on the [namespaces page](https://central.sonatype.com/publishing/namespaces).
2. **Token.** Create one on the [token page](https://central.sonatype.com/usertoken). It's shown only
   once. Put it in `~/.m2/settings.xml`, never in this repository:

   ```xml
   <settings>
       <servers>
           <server>
               <id>central</id>
               <username>the token's username</username>
               <password>the token's password</password>
           </server>
       </servers>
   </settings>
   ```

3. **Signing key.** Create it with your name and an address you don't mind sharing. A GitHub no-reply
   address is fine.

   ```bash
   gpg --quick-generate-key "Your Name <you@example.com>" rsa4096 sign 2y
   ```

   Check the name and address it prints, because the key server in the next step keeps them for good.
   Then send the public half there. Replace `FINGERPRINT` with the 40 characters printed under `pub`:

   ```bash
   gpg --keyserver keyserver.ubuntu.com --send-keys FINGERPRINT
   ```

## Each release

The steps are written for 0.1.0.

1. Check that `main` is pushed and CI is green.
2. Set the version in `pom.xml` to `0.1.0`. In `README.md`, set it under Install and update the
   status line.
3. Commit, then build, test, sign and upload:

   ```bash
   git commit -am "Release 0.1.0"
   mvn clean deploy -Prelease
   ```

   Docker has to be running, because all tests run first. If one fails, nothing is signed or
   uploaded. GPG asks for the key's passphrase. If you have more than one key, add
   `-Dgpg.keyname=FINGERPRINT`. If Maven Central rejects the files, the build fails and prints why.
4. Open the [deployments page](https://central.sonatype.com/publishing/deployments) and press
   **Publish**, or drop the upload to start over.
5. Tag the release and push:

   ```bash
   git tag v0.1.0
   git push origin main v0.1.0
   ```

6. Create the release page with the [GitHub CLI](https://cli.github.com):

   ```bash
   gh release create v0.1.0 --verify-tag --title 0.1.0
   ```

   Choose **Write my own** and describe what changed in a few lines. The page isn't public until you
   choose **Publish release** at the end.
7. Set the version in `pom.xml` to the next snapshot, such as `0.2.0-SNAPSHOT`. Commit and push.

## Trying it without uploading

With a release version in `pom.xml`:

```bash
mvn clean deploy -Prelease -DskipITs -DskipUpload
```

This leaves the files that would be uploaded in `target/central-publishing/central-bundle.zip`.
Without a signing key, add `-Dgpg.skip`.
