#include "IoUringContext.h"
#include "../Acceptor.h"
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>

namespace trantor
{
void Acceptor::enableIoUring()
{
    if (auto *context = loop_->tryIoUring())
        uring_ = context->attach(sock_.fd(), this,
            [](void *owner, IoUringSlot::Event event, int fd, BlockMemPool::ByteBlock *) {
                auto &self = *static_cast<Acceptor *>(owner);
                if (event == IoUringSlot::Event::AcceptError)
                {
                    if (fd == -EMFILE)
                    {
                        if (self.idleFd_ >= 0) ::close(self.idleFd_);
                        InetAddress peer;
                        int rejected = self.sock_.accept(&peer);
                        if (rejected >= 0) ::close(rejected);
                        self.idleFd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
                    }
                    return;
                }
                if (!self.newConnectionCallback_)
                {
                    ::close(fd);
                    return;
                }
                // TcpConnectionImpl resolves peerAddr lazily. No shared
                // sockaddr across multishot accepts and no per-accept getpeername.
                InetAddress peer{};
                if (self.afterAcceptSetSockOptCallback_)
                    self.afterAcceptSetSockOptCallback_(fd);
                self.newConnectionCallback_(fd, peer);
            }, true);
}
}
