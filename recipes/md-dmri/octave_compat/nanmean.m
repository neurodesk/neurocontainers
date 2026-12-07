function y = nanmean(x, dim)
% Added by NeuroContainers (2026-12-07) for GNU Octave compatibility with
% md-dmri: restores legacy MATLAB nanmean() removed in octave-statistics >= 1.6.

if (nargin < 2 || isempty(dim))
    y = mean(x, 'omitnan');
else
    y = mean(x, dim, 'omitnan');
end
end
