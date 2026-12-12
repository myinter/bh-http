#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/inner/BufferNode.h>
namespace trantor
{
class MemBufferNode : public BufferNode
{
  public:
    MemBufferNode() = default;

    void getData(const char *&data, size_t &len) override
    {
        data = buffer_.peek();
        len = buffer_.readableBytes();
    }
    void retrieve(size_t len) override
    {
        buffer_.retrieve(len);
    }
    long long remainingBytes() const override
    {
        if (isDone_)
            return 0;
        return static_cast<long long>(buffer_.readableBytes());
    }
    bool canAppend() const override { return true; }
    void append(const char *data, size_t len) override
    {
        buffer_.append(data, len);
    }

  private:
    trantor::MsgBuffer buffer_;
};
class SharedBufferNode : public BufferNode
{
  public:
    SharedBufferNode(std::shared_ptr<MsgBuffer> header,
                     std::shared_ptr<const void> bodyOwner,
                     std::string_view body)
        : header_(std::move(header)), bodyOwner_(std::move(bodyOwner)), body_(body)
    {
    }

    void getData(const char *&data, size_t &len) override
    {
        const auto bytes = header_->readableBytes() != 0
                               ? std::string_view(header_->peek(), header_->readableBytes())
                               : body_;
        data = bytes.data();
        len = bytes.size();
    }

    std::string_view nextData() const override
    {
        return header_->readableBytes() != 0 ? body_ : std::string_view{};
    }

    void retrieve(size_t len) override
    {
        const auto headerBytes = std::min(len, header_->readableBytes());
        header_->retrieve(headerBytes);
        body_.remove_prefix(len - headerBytes);
    }

    long long remainingBytes() const override
    {
        return static_cast<long long>(header_->readableBytes() + body_.size());
    }

  private:
    std::shared_ptr<MsgBuffer> header_;
    std::shared_ptr<const void> bodyOwner_;
    std::string_view body_;
};

BufferNodePtr BufferNode::newSharedBufferNode(std::shared_ptr<MsgBuffer> header,
                                             std::shared_ptr<const void> bodyOwner,
                                             std::string_view body)
{
    return make_segmented_shared<SharedBufferNode>(
        std::move(header), std::move(bodyOwner), body);
}

BufferNodePtr BufferNode::newMemBufferNode()
{
    return make_segmented_shared<MemBufferNode>();
}
}  // namespace trantor
