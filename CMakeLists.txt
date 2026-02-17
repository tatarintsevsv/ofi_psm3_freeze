cmake_minimum_required(VERSION 3.5)

project(ofi_psm3_freeze LANGUAGES C)

add_executable(ofi_psm3_freeze main.c)
target_link_libraries(ofi_psm3_freeze pthread)
target_link_libraries(ofi_psm3_freeze fabric)
