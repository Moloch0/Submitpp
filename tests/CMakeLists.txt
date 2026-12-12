add_executable(submitpp-offline offline.cpp)
target_link_libraries(submitpp-offline PRIVATE submitpp)
add_test(NAME submitpp.offline COMMAND submitpp-offline ${CMAKE_CURRENT_SOURCE_DIR}/fake_slurm.sh)
set_tests_properties(submitpp.offline PROPERTIES TIMEOUT 30)

# Real jobs require an explicit build and invocation outside CTest.
add_executable(submitpp-live EXCLUDE_FROM_ALL live.cpp)
target_link_libraries(submitpp-live PRIVATE SubmitPP::submitpp)
