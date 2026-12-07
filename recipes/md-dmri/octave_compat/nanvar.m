function y = nanvar(x, opt, dim)
% Added by NeuroContainers (2026-12-07) for GNU Octave compatibility with
% md-dmri: restores legacy MATLAB nanvar() removed in octave-statistics >= 1.6.

if (nargin < 2 || isempty(opt)), opt = 0; end
if (nargin < 3 || isempty(dim))
    y = var(x, opt, 'omitnan');
else
    y = var(x, opt, dim, 'omitnan');
end
end
