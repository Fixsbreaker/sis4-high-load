# The binaries are cross-compiled on the host by scripts/k8s_build.sh (static, CGO off), so
# the image is only the binaries: no shell, no package manager, about 40 MB.
FROM scratch
COPY bin/linux/server bin/linux/worker bin/linux/loadtest /
USER 65532:65532
ENTRYPOINT ["/server"]
