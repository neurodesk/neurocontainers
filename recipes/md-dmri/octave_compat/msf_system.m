function [status, result, cmd_full] = msf_system(cmd)
% function [status, result, cmd_full] = msf_system(cmd)
%
% Modified by NeuroContainers (2026-12-07) to replace upstream msf/msf_system.m
% for GNU Octave and container environments:
% - Avoids "$SHELL --login -c", which fails when SHELL is unset or /bin/sh.
% - Safely probes for pigz without invoking it interactively on stdin.

if (strcmp(strtrim(cmd), 'pigz'))
    cmd_full = 'command -v pigz >/dev/null 2>&1';
else
    cmd_full = cmd;
end

[status, result] = system(cmd_full);
end
