# Both the source tree and the pip SDK place this file next to ../src and ../include.
function(submitpp_add_library target)
    get_filename_component(root "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/.." ABSOLUTE)
    add_library(${target} ${ARGN}
        "${root}/src/protocol.cpp" "${root}/src/slurm.cpp" "${root}/src/submission.cpp"
        "${root}/src/cli.cpp" "${root}/src/native.cpp" "${root}/src/native_loader.cpp")
    add_library(SubmitPP::submitpp ALIAS ${target})
    set_target_properties(${target} PROPERTIES POSITION_INDEPENDENT_CODE ON)
    target_compile_features(${target} PUBLIC cxx_std_20)
    target_include_directories(${target} PUBLIC "$<BUILD_INTERFACE:${root}/include>")
    target_link_libraries(${target} PUBLIC nlohmann_json::nlohmann_json
        PRIVATE Threads::Threads ZLIB::ZLIB ${CMAKE_DL_LIBS})
endfunction()
