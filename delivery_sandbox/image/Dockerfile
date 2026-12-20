# The delivery sandbox host: one Linux "server" with its own Docker daemon and sshd.
#
# It runs privileged because its daemon needs it (Docker-in-Docker). Everything a delivery creates
# (images, containers, networks, volumes) lives inside that daemon, so the workstation's Docker
# never sees it and removing this container and its data volume removes all of it.
FROM docker:29.8.1-dind

# GNU coreutils and findutils: the delivery commands use `mv -T` and `find -printf` as on a server.
# openssh-client-default is upgraded with the server, which needs the matching common package.
RUN apk add --no-cache --upgrade openssh-client-default openssh-server coreutils findutils tar

# The deploy user of the sandbox (uid and gid 1000, member of the daemon's group `docker`); the
# password field "*" allows key logins only.
RUN addgroup -g 1000 deploy \
    && adduser -D -u 1000 -G deploy deploy \
    && addgroup deploy docker \
    && sed -i 's/^deploy:!/deploy:*/' /etc/shadow \
    && printf '%s\n' \
        'PasswordAuthentication no' \
        'KbdInteractiveAuthentication no' \
        'PermitRootLogin no' \
        'AllowUsers deploy' \
        'AllowTcpForwarding no' \
        'SetEnv PATH=/usr/local/bin:/usr/bin:/bin' \
        > /etc/ssh/sshd_config

EXPOSE 22

# Host keys are generated at start, never baked into the image. The daemon listens on its unix
# socket only.
ENTRYPOINT ["sh", "-c", "ssh-keygen -A && /usr/sbin/sshd && exec dockerd-entrypoint.sh dockerd --host=unix:///var/run/docker.sock"]
