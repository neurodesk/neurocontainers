function msf_mkdir(folder_path)
% function msf_mkdir(folder_path)
%
% Modified by NeuroContainers (2026-12-07) to replace upstream msf/msf_mkdir.m
% for GNU Octave: avoids MATLAB's bang shell escape ('!mkdir -p ...'), which is
% parsed as logical NOT in Octave.

if (isempty(folder_path)), return; end
if (exist(folder_path, 'dir')), return; end

[status, msg] = mkdir(folder_path);
if (~status)
    error('msf_mkdir: could not make directory %s (%s)', folder_path, msg);
end
end
