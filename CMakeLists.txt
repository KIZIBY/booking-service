cmake_minimum_required(VERSION 3.14)
project(ticketing CXX)

find_package(userver COMPONENTS core postgresql redis rabbitmq REQUIRED)

# Общий код: доставка сообщений, HTTP-помощники, идемпотентность запросов.
add_library(ticketing_common STATIC src/common/messaging.cpp src/common/http.cpp)
target_include_directories(ticketing_common PUBLIC src)
target_link_libraries(ticketing_common PUBLIC userver::core userver::postgresql userver::rabbitmq)

add_executable(relay src/relay/main.cpp)
target_link_libraries(relay ticketing_common)

# Исходники сервиса: все .cpp в его каталоге.
foreach(service booking payments events waitlist ticketing notifications)
    file(GLOB sources CONFIGURE_DEPENDS src/${service}/*.cpp)
    add_executable(${service}_service ${sources})
    target_link_libraries(${service}_service ticketing_common)
endforeach()
target_link_libraries(booking_service userver::redis)
