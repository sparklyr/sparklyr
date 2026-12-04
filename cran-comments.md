## Submission

- Adds support for Spark 4.3.

- The JARs are rebuilt against Spark 3.5.10 and 4.0.5.

- Fixed `spark_apply()`, and any `invoke()` on `SparkEnv`, failing on Spark 4.3
with `ClassNotFoundException: com.google.protobuf.MessageOrBuilder`. Spark 4.3
uses a protobuf class in a `SparkEnv` method signature, and does not ship the
protobuf runtime it needs. When Java reflection cannot load the methods of a
class, `invoke()` now reads the methods from the class file, and calls the
matching one through a `MethodHandle`.

- Fixed `copy_to()`, `collect()`, and `spark_apply()` failing with Arrow on
Spark 4.3 with `NoSuchMethodError` for `ArrowUtils.toArrowSchema`. Spark 4.3
added a fifth argument to that method. The JAR now finds the version that
exists at runtime (#3544).

- Fixed `spark_connect()` failing on Kubernetes (`k8s://`) masters when
`spark-defaults.conf` sets `spark.submit.deployMode cluster`, due to the gateway
inheriting that deploy mode and launching in a separate driver pod instead of
locally. The gateway is now started in client mode unless
`sparklyr.shell.deploy-mode` or `sparklyr.shell.master` is set, as
`spark_config_kubernetes()` does. Connection failures are also easier to
diagnose: the gateway connection loop now actually retries and includes the
spark-submit log in the final error, and `options(sparklyr.log.console = TRUE)`,
which that error recommends, now works (@grantmcdermott / #3541).

## Test environments

- Spark 4.3: Ubuntu 26.04.1 LTS (x86_64, linux-gnu), R version 4.6.2 (2026-10-29)
- Spark 4.3 w Arrow: Ubuntu 26.04.1 LTS (x86_64, linux-gnu), R version 4.6.2 (2026-10-29)

## R CMD check environments

- Windows Server 2022 x64 (build 26100) (x86_64, mingw32), R version 4.6.2 (2026-10-29 ucrt)
- Ubuntu 26.04.1 LTS (x86_64, linux-gnu), R version 4.6.2 (2026-10-29)
- Ubuntu 26.04.1 LTS (x86_64, linux-gnu), R Under development (unstable) (2026-11-30 r91009)
- macOS Tahoe 26.7.2 (aarch64, darwin23), R version 4.6.2 (2026-10-29)

## R CMD check results

0 errors ✔ | 0 warnings ✔ | 0 notes ✔

## revdepcheck results

We checked 35 reverse dependencies (34 from CRAN + 1 from Bioconductor),
comparing R CMD check results across CRAN and dev versions of this package.

 * We saw 0 new problems
 * We failed to check 0 packages
