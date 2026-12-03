FROM booking-userver:3.3 AS build
COPY CMakeLists.txt /src/
COPY src /src/src
RUN cmake -S /src -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build /build

FROM booking-userver:3.3
COPY --from=build /build/booking_service /build/payments_service /build/events_service /build/waitlist_service /build/ticketing_service /build/notifications_service /build/relay /app/
COPY configs /app/configs
COPY docker/run.sh /app/run.sh
ENTRYPOINT ["/app/run.sh"]
