FROM node:alpine3.22

WORKDIR /app

COPY index.js index.html package.json start.sh supervise.sh ./

EXPOSE 3000/tcp

# busybox-extras 提供轻量的 httpd（约 1MB），用于低内存模式下提供订阅；若不可用，start.sh 会自动退回 Node 常驻模式
RUN apk update && apk upgrade &&\
    apk add --no-cache openssl gcompat busybox-extras &&\
    chmod +x index.js start.sh supervise.sh

CMD ["sh", "/app/start.sh"]
