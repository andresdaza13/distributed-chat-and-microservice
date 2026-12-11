FROM nginx:1.27-alpine

RUN apk add --no-cache wget

COPY web-cliente/nginx.conf /etc/nginx/conf.d/default.conf
COPY web-cliente/index.html /usr/share/nginx/html/index.html

EXPOSE 80
