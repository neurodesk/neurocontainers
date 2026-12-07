function setup_paths(do_restore_path)
% function setup_paths(do_restore_path)
%
% Modified by NeuroContainers (2026-12-07) to replace upstream setup_paths.m
% for GNU Octave:
% - Preserves Octave Forge packages and /opt/md-dmri/octave_compat on the path
%   instead of calling restoredefaultpath.
% - Dynamically adds every subdirectory under /opt/md-dmri/methods and
%   /opt/md-dmri/tools in deterministic sorted order so all installed methods
%   and tools resolve consistently with "md-dmri --methods".

if (nargin < 1), do_restore_path = 0; end %#ok<NASGU>

root_dir = '/opt/md-dmri';

core_dirs = { ...
    'mdm', ...
    'mio', ...
    'mio/elastix', ...
    'mio/fsl', ...
    'msf' ...
};

for k = 1:numel(core_dirs)
    d = fullfile(root_dir, core_dirs{k});
    if (exist(d, 'dir'))
        addpath(d, '-end');
    end
end

for parent = {'methods', 'tools'}
    parent_dir = fullfile(root_dir, parent{1});
    if (~exist(parent_dir, 'dir')), continue; end
    entries = dir(parent_dir);
    names = {};
    for k = 1:numel(entries)
        if (entries(k).isdir && ~strcmp(entries(k).name, '.') && ~strcmp(entries(k).name, '..'))
            names{end + 1} = entries(k).name; %#ok<AGROW>
        end
    end
    names = sort(names);
    for k = 1:numel(names)
        addpath(fullfile(parent_dir, names{k}), '-end');
    end
end

addpath(fullfile(root_dir, 'octave_compat'), '-begin');
end
