FROM php:8.3-cli-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
        libevent-dev \
        libssl-dev \
        pkg-config \
        git \
        unzip \
    && docker-php-ext-install -j$(nproc) sockets pcntl posix opcache \
    && printf "\n\n\n\n\n\n\n\n\n" | pecl install event \
    && echo "extension=event.so" > /usr/local/etc/php/conf.d/zz-event.ini \
    && printf "opcache.enable=1\nopcache.enable_cli=1\nopcache.jit=tracing\nopcache.jit_buffer_size=64M\n" > /usr/local/etc/php/conf.d/zz-jit.ini \
    && php -m | grep -i "^event$" \
    && php -m | grep -i "^sockets$" \
    && rm -rf /var/lib/apt/lists/* /tmp/pear

COPY --from=composer:2 /usr/bin/composer /usr/bin/composer

WORKDIR /app
COPY composer.json /app/composer.json
RUN composer install --no-dev --no-interaction --no-scripts --optimize-autoloader

COPY src /app/src
COPY examples /app/examples
RUN composer dump-autoload --no-dev --optimize --no-interaction

EXPOSE 9000/udp 1236/tcp
CMD ["php", "/app/examples/start_all.php", "start"]
